use std::collections::{BTreeMap, BTreeSet, HashMap};

use regex::Regex;
use serde_json::json;

use crate::{
    Result,
    config::{CodeFormatConfig, OcrConfig},
    domain::{OcrLine, OcrResult},
};

#[derive(Debug, Clone)]
pub struct DetectionCandidate {
    pub candidate_id: i64,
    pub timestamp_ms: i64,
    pub raw_code: String,
    pub normalized_code: String,
    pub dedupe_code: String,
    pub format_id: String,
    pub score: f64,
    pub mean_confidence: f64,
    pub variant: String,
}

#[derive(Debug, Clone)]
pub struct DetectionDecision {
    pub candidate_id: i64,
    pub raw_code: String,
    pub normalized_code: String,
    pub dedupe_code: String,
    pub format_id: String,
    pub matched_pattern: String,
    pub confidence_score: f64,
    pub occurrence_count: usize,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
    pub time_bucket: i64,
    pub status: String,
    pub evidence_json: serde_json::Value,
}

#[derive(Debug, Clone)]
pub struct SuspiciousWindow {
    pub start_ms: i64,
    pub end_ms: i64,
}

#[derive(Debug, Clone)]
pub struct DetectionValidator {
    compiled_formats: Vec<CompiledFormat>,
    noise_words: BTreeSet<String>,
    suspicious_score: f64,
    detection_score: f64,
    notify_score: f64,
    min_mean_confidence: f64,
}

#[derive(Debug, Clone)]
struct CompiledFormat {
    config: CodeFormatConfig,
    regex: Regex,
}

impl DetectionValidator {
    pub fn from_config(config: &OcrConfig) -> Result<Self> {
        let mut compiled_formats = Vec::with_capacity(config.formats.len());
        for format in &config.formats {
            compiled_formats.push(CompiledFormat {
                config: format.clone(),
                regex: Regex::new(&format.regex)?,
            });
        }

        Ok(Self {
            compiled_formats,
            noise_words: config
                .noise_words
                .iter()
                .map(|word| word.to_ascii_uppercase())
                .collect(),
            suspicious_score: config.suspicious_score,
            detection_score: config.detection_score,
            notify_score: config.notify_score,
            min_mean_confidence: config.min_mean_confidence,
        })
    }

    pub fn baseline_candidates(
        &self,
        candidate_id: i64,
        timestamp_ms: i64,
        results: &[OcrResult],
    ) -> Vec<DetectionCandidate> {
        let mut candidates = Vec::new();

        for result in results {
            if result.mean_confidence < self.min_mean_confidence {
                continue;
            }

            for line in &result.lines {
                candidates.extend(self.extract_candidates(
                    candidate_id,
                    timestamp_ms,
                    line,
                    &result.variant,
                ));
            }
        }

        candidates
    }

    pub fn build_suspicious_windows(
        &self,
        candidates: &[DetectionCandidate],
        dense_window_seconds: u64,
        merge_seconds: u64,
        max_windows: usize,
    ) -> Vec<SuspiciousWindow> {
        let mut points: Vec<i64> = candidates
            .iter()
            .filter(|candidate| candidate.score >= self.suspicious_score)
            .map(|candidate| candidate.timestamp_ms)
            .collect();
        points.sort_unstable();

        let half = (dense_window_seconds as i64 * 1000) / 2;
        let merge_ms = merge_seconds as i64 * 1000;
        let mut windows: Vec<SuspiciousWindow> = Vec::new();

        for point in points {
            let start = point.saturating_sub(half);
            let end = point + half;

            if let Some(last) = windows.last_mut() {
                if start <= last.end_ms + merge_ms {
                    last.end_ms = last.end_ms.max(end);
                    continue;
                }
            }

            windows.push(SuspiciousWindow {
                start_ms: start,
                end_ms: end,
            });

            if windows.len() >= max_windows {
                break;
            }
        }

        windows
    }

    pub fn finalize(&self, candidates: &[DetectionCandidate]) -> Vec<DetectionDecision> {
        let mut grouped: BTreeMap<(String, i64), Vec<&DetectionCandidate>> = BTreeMap::new();

        for candidate in candidates {
            let time_bucket = candidate.timestamp_ms / 2000;
            grouped
                .entry((candidate.normalized_code.clone(), time_bucket))
                .or_default()
                .push(candidate);
        }

        let mut decisions = Vec::new();
        for ((normalized_code, time_bucket), entries) in grouped {
            let dedupe_code = entries
                .first()
                .map(|entry| entry.dedupe_code.clone())
                .unwrap_or_else(|| normalized_code.clone());
            let raw_code = entries
                .first()
                .map(|entry| entry.raw_code.clone())
                .unwrap_or_else(|| normalized_code.clone());
            let format_id = entries
                .first()
                .map(|entry| entry.format_id.clone())
                .unwrap_or_else(|| "unknown".to_string());
            let first_seen_ms = entries
                .iter()
                .map(|entry| entry.timestamp_ms)
                .min()
                .unwrap_or(0);
            let last_seen_ms = entries
                .iter()
                .map(|entry| entry.timestamp_ms)
                .max()
                .unwrap_or(0);
            let max_score = entries
                .iter()
                .map(|entry| entry.score)
                .fold(0.0_f64, f64::max);
            let occurrence_count = entries.len();
            let variant_count = entries
                .iter()
                .map(|entry| entry.variant.clone())
                .collect::<BTreeSet<_>>()
                .len();
            let repetition_bonus = ((occurrence_count.saturating_sub(1)) as f64 * 10.0).min(20.0);
            let variant_bonus = if variant_count > 1 { 10.0 } else { 0.0 };
            let stability_bonus = if occurrence_count > 1 && (last_seen_ms - first_seen_ms) <= 4000
            {
                5.0
            } else {
                0.0
            };
            let confidence_score =
                (max_score + repetition_bonus + variant_bonus + stability_bonus).min(100.0);
            let status = if confidence_score >= self.detection_score {
                "confirmed"
            } else {
                "candidate"
            };
            let evidence_json = json!({
                "occurrence_count": occurrence_count,
                "variant_count": variant_count,
                "time_range_ms": [first_seen_ms, last_seen_ms],
                "notify_score_threshold": self.notify_score,
                "candidate_scores": entries.iter().map(|entry| entry.score).collect::<Vec<_>>(),
            });
            let candidate_id = entries
                .first()
                .map(|entry| entry.candidate_id)
                .unwrap_or_default();

            decisions.push(DetectionDecision {
                candidate_id,
                raw_code,
                normalized_code,
                dedupe_code,
                format_id: format_id.clone(),
                matched_pattern: format_id,
                confidence_score,
                occurrence_count,
                first_seen_ms,
                last_seen_ms,
                time_bucket,
                status: status.to_string(),
                evidence_json,
            });
        }

        decisions
    }

    pub fn should_notify(&self, decision: &DetectionDecision) -> bool {
        decision.confidence_score >= self.notify_score
    }

    fn extract_candidates(
        &self,
        candidate_id: i64,
        timestamp_ms: i64,
        line: &OcrLine,
        variant: &str,
    ) -> Vec<DetectionCandidate> {
        let cleaned = sanitize_text(&line.text);
        if cleaned.is_empty() || self.is_noise(&cleaned) {
            return vec![];
        }

        let fragments = fragments_from_line(&cleaned);
        let mut seen = HashMap::<(String, String), f64>::new();

        for fragment in fragments {
            for format in &self.compiled_formats {
                if let Some((normalized, dedupe_code)) = normalize_for_format(&fragment, format) {
                    if !format.regex.is_match(&normalized) {
                        continue;
                    }

                    let score = self.score_candidate(&normalized, line.mean_confidence, format);
                    seen.entry((normalized.clone(), format.config.id.clone()))
                        .and_modify(|existing| *existing = existing.max(score))
                        .or_insert(score);

                    let _ = dedupe_code;
                }
            }
        }

        seen.into_iter()
            .filter_map(|((normalized_code, format_id), score)| {
                self.compiled_formats
                    .iter()
                    .find(|format| format.config.id == format_id)
                    .map(|format| DetectionCandidate {
                        candidate_id,
                        timestamp_ms,
                        raw_code: normalized_code.clone(),
                        dedupe_code: if format.config.strip_separators_for_dedupe {
                            normalized_code.replace('-', "")
                        } else {
                            normalized_code.clone()
                        },
                        normalized_code,
                        format_id,
                        score,
                        mean_confidence: line.mean_confidence,
                        variant: variant.to_string(),
                    })
            })
            .collect()
    }

    fn score_candidate(
        &self,
        normalized_code: &str,
        mean_confidence: f64,
        format: &CompiledFormat,
    ) -> f64 {
        let ocr_component = (mean_confidence.clamp(0.0, 100.0) / 100.0) * 30.0;
        let regex_component = 25.0;
        let alpha_count = normalized_code
            .chars()
            .filter(|character| character.is_ascii_alphabetic())
            .count();
        let digit_count = normalized_code
            .chars()
            .filter(|character| character.is_ascii_digit())
            .count();
        let total_count = normalized_code
            .chars()
            .filter(|character| character.is_ascii_alphanumeric())
            .count()
            .max(1);
        let density_component = (total_count as f64 / normalized_code.len().max(1) as f64) * 10.0;
        let mixed_component = if alpha_count > 0 && digit_count > 0 {
            5.0
        } else {
            0.0
        };
        let repeated_penalty = repeated_character_penalty(normalized_code);
        let length_fit = if normalized_code.len() >= format.config.min_len
            && normalized_code.len() <= format.config.max_len
        {
            10.0
        } else {
            0.0
        };

        (ocr_component + regex_component + density_component + mixed_component + length_fit
            - repeated_penalty)
            .clamp(0.0, 100.0)
    }

    fn is_noise(&self, text: &str) -> bool {
        let upper = text.to_ascii_uppercase();
        self.noise_words.iter().any(|word| upper.contains(word))
    }
}

fn sanitize_text(input: &str) -> String {
    input
        .chars()
        .map(|character| match character {
            '–' | '—' | '_' | ' ' => '-',
            _ => character,
        })
        .filter(|character| !character.is_control())
        .collect::<String>()
        .trim_matches(|character: char| !character.is_ascii_alphanumeric() && character != '-')
        .to_ascii_uppercase()
}

fn fragments_from_line(text: &str) -> Vec<String> {
    let mut fragments = BTreeSet::new();
    fragments.insert(text.to_string());

    for token in
        text.split(|character: char| !(character.is_ascii_alphanumeric() || character == '-'))
    {
        if !token.is_empty() {
            fragments.insert(token.to_string());
        }
    }

    fragments.into_iter().collect()
}

fn normalize_for_format(fragment: &str, format: &CompiledFormat) -> Option<(String, String)> {
    let mut normalized = fragment
        .trim_matches(|character: char| !character.is_ascii_alphanumeric() && character != '-')
        .replace("--", "-");
    normalized = normalized.trim_matches('-').to_string();

    if normalized.is_empty() {
        return None;
    }

    let dedupe = if format.config.strip_separators_for_dedupe {
        normalized.replace('-', "")
    } else {
        normalized.clone()
    };

    if format.regex.is_match(&normalized) {
        return Some((normalized, dedupe));
    }

    if !format.config.allow_ambiguous_replacements {
        return None;
    }

    let replacements = [('O', '0'), ('I', '1'), ('L', '1'), ('S', '5'), ('B', '8')];
    let mut repaired = normalized.clone();
    for (from, to) in replacements {
        repaired = repaired.replace(from, &to.to_string());
        if format.regex.is_match(&repaired) {
            let repaired_dedupe = if format.config.strip_separators_for_dedupe {
                repaired.replace('-', "")
            } else {
                repaired.clone()
            };
            return Some((repaired, repaired_dedupe));
        }
    }

    None
}

fn repeated_character_penalty(text: &str) -> f64 {
    let mut max_run = 1usize;
    let mut current_run = 1usize;
    let mut previous = None;

    for character in text.chars() {
        if Some(character) == previous {
            current_run += 1;
            max_run = max_run.max(current_run);
        } else {
            current_run = 1;
            previous = Some(character);
        }
    }

    if max_run >= 4 { 10.0 } else { 0.0 }
}

#[cfg(test)]
mod tests {
    use crate::config::OcrConfig;

    use super::DetectionValidator;

    #[test]
    fn normalizes_ambiguous_characters_when_allowed() {
        let format = super::CompiledFormat {
            config: crate::config::CodeFormatConfig {
                id: "requires_digit_suffix".to_string(),
                regex: "^[A-Z0-9]{4}-[A-Z0-9]{3}[0-9]$".to_string(),
                min_len: 9,
                max_len: 9,
                min_score_to_alert: 80.0,
                allow_ambiguous_replacements: true,
                strip_separators_for_dedupe: true,
            },
            regex: regex::Regex::new("^[A-Z0-9]{4}-[A-Z0-9]{3}[0-9]$").unwrap(),
        };
        let normalized = super::normalize_for_format("ABCD-EFGO", &format).unwrap();
        assert_eq!(normalized.0, "ABCD-EFG0");
    }

    #[test]
    fn builds_time_bucketed_decisions() {
        let validator = DetectionValidator::from_config(&OcrConfig::default()).unwrap();
        let decisions = validator.finalize(&[
            crate::domain::validation::DetectionCandidate {
                candidate_id: 1,
                timestamp_ms: 1000,
                raw_code: "ABCD-EFGH".to_string(),
                normalized_code: "ABCD-EFGH".to_string(),
                dedupe_code: "ABCDEFGH".to_string(),
                format_id: "segmented_code".to_string(),
                score: 75.0,
                mean_confidence: 90.0,
                variant: "psm6".to_string(),
            },
            crate::domain::validation::DetectionCandidate {
                candidate_id: 2,
                timestamp_ms: 2200,
                raw_code: "ABCD-EFGH".to_string(),
                normalized_code: "ABCD-EFGH".to_string(),
                dedupe_code: "ABCDEFGH".to_string(),
                format_id: "segmented_code".to_string(),
                score: 75.0,
                mean_confidence: 88.0,
                variant: "psm11".to_string(),
            },
        ]);

        assert_eq!(decisions.len(), 2);
    }

    #[test]
    fn extracts_four_segment_five_char_code() {
        let validator = DetectionValidator::from_config(&OcrConfig::default()).unwrap();
        let candidates = validator.baseline_candidates(
            7,
            12_000,
            &[crate::domain::OcrResult {
                engine: "ocrs".to_string(),
                variant: "full".to_string(),
                raw_text: "YDQCJ-67USQ-RUSFZ-O2EN9".to_string(),
                normalized_text: "YDQCJ-67USQ-RUSFZ-O2EN9".to_string(),
                mean_confidence: 92.0,
                token_count: 1,
                lines: vec![crate::domain::OcrLine {
                    text: "YDQCJ-67USQ-RUSFZ-O2EN9".to_string(),
                    mean_confidence: 92.0,
                }],
            }],
        );

        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].format_id, "segmented_code_5x4");
        assert_eq!(candidates[0].normalized_code, "YDQCJ-67USQ-RUSFZ-O2EN9");
        assert_eq!(candidates[0].dedupe_code, "YDQCJ67USQRUSFZO2EN9");
    }
}
