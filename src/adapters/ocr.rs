use std::path::{Path, PathBuf};

use image::{RgbImage, imageops};
use ocrs::{ImageSource, OcrEngine as OcrsRuntime, OcrEngineParams};
use reqwest::Client;
use rten::Model;

use crate::{
    Result,
    config::OcrConfig,
    domain::{ExtractedFrame, OcrEngine, OcrLine, OcrResult},
    error::AppError,
};

#[derive(Debug, Clone)]
pub struct LocalOcrEngine {
    config: OcrConfig,
    client: Client,
}

impl LocalOcrEngine {
    pub fn new(config: &OcrConfig) -> Result<Self> {
        Ok(Self {
            config: config.clone(),
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(120))
                .build()?,
        })
    }

    pub async fn fetch_models(&self) -> Result<()> {
        tokio::fs::create_dir_all(&self.config.model_dir).await?;
        self.fetch_if_missing(
            self.config.detection_model_path(),
            &self.config.detection_model_url,
        )
        .await?;
        self.fetch_if_missing(
            self.config.recognition_model_path(),
            &self.config.recognition_model_url,
        )
        .await?;
        Ok(())
    }

    pub fn models_ready(&self) -> bool {
        self.config.detection_model_path().exists() && self.config.recognition_model_path().exists()
    }

    pub fn missing_models(&self) -> Vec<PathBuf> {
        [
            self.config.detection_model_path(),
            self.config.recognition_model_path(),
        ]
        .into_iter()
        .filter(|path| !path.exists())
        .collect()
    }

    async fn fetch_if_missing(&self, path: PathBuf, url: &str) -> Result<()> {
        if path.exists() {
            return Ok(());
        }

        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        let bytes = self
            .client
            .get(url)
            .send()
            .await?
            .error_for_status()?
            .bytes()
            .await?;
        let temp_path = path.with_extension("download");
        tokio::fs::write(&temp_path, &bytes).await?;
        tokio::fs::rename(&temp_path, &path).await?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl OcrEngine for LocalOcrEngine {
    async fn read_frame(
        &self,
        frame: &ExtractedFrame,
        _output_dir: &Path,
        _config: &OcrConfig,
    ) -> Result<Vec<OcrResult>> {
        let config = self.config.clone();
        let frame_path = frame.path.clone();
        tokio::task::spawn_blocking(move || run_ocr_variants(&config, &frame_path))
            .await
            .map_err(|error| AppError::Validation(format!("OCR worker failed: {error}")))?
    }
}

fn run_ocr_variants(config: &OcrConfig, frame_path: &Path) -> Result<Vec<OcrResult>> {
    let detection_model = Model::load_file(config.detection_model_path()).map_err(|error| {
        AppError::InvalidConfig(format!("failed to load OCR detection model: {error}"))
    })?;
    let recognition_model = Model::load_file(config.recognition_model_path()).map_err(|error| {
        AppError::InvalidConfig(format!("failed to load OCR recognition model: {error}"))
    })?;
    let engine = OcrsRuntime::new(OcrEngineParams {
        detection_model: Some(detection_model),
        recognition_model: Some(recognition_model),
        ..Default::default()
    })
    .map_err(|error| AppError::Validation(format!("failed to initialize OCR engine: {error}")))?;

    let image = image::open(frame_path)
        .map_err(|error| AppError::Validation(format!("failed to open frame for OCR: {error}")))?
        .into_rgb8();

    let mut results = Vec::new();
    for (variant_name, variant_image) in build_variants(image, config.max_variant_dimension) {
        let image_source =
            ImageSource::from_bytes(variant_image.as_raw(), variant_image.dimensions()).map_err(
                |error| {
                    AppError::Validation(format!("failed to prepare OCR image source: {error}"))
                },
            )?;
        let input = engine.prepare_input(image_source).map_err(|error| {
            AppError::Validation(format!("failed to prepare OCR input: {error}"))
        })?;
        let word_rects = engine.detect_words(&input).map_err(|error| {
            AppError::Validation(format!("failed to detect OCR words: {error}"))
        })?;
        let line_rects = engine.find_text_lines(&input, &word_rects);
        let line_texts = engine
            .recognize_text(&input, &line_rects)
            .map_err(|error| {
                AppError::Validation(format!("failed to recognize OCR text: {error}"))
            })?;

        let lines = line_texts
            .iter()
            .flatten()
            .map(|line| line.to_string())
            .map(|text| OcrLine {
                mean_confidence: estimate_line_confidence(&text),
                text,
            })
            .filter(|line| line.text.len() > 1)
            .collect::<Vec<_>>();

        if lines.is_empty() {
            continue;
        }

        let raw_text = lines
            .iter()
            .map(|line| line.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let mean_confidence =
            lines.iter().map(|line| line.mean_confidence).sum::<f64>() / lines.len() as f64;
        results.push(OcrResult {
            engine: "ocrs".to_string(),
            variant: variant_name,
            raw_text: raw_text.clone(),
            normalized_text: raw_text.to_ascii_uppercase(),
            mean_confidence,
            token_count: lines.len(),
            lines,
        });
    }

    Ok(results)
}

fn build_variants(image: RgbImage, max_dimension: u32) -> Vec<(String, RgbImage)> {
    let base = downscale_if_needed(image, max_dimension);
    let (width, height) = base.dimensions();
    let third = (height / 3).max(1);
    let center_y = height.saturating_sub(third) / 2;

    vec![
        ("full".to_string(), base.clone()),
        (
            "top".to_string(),
            imageops::crop_imm(&base, 0, 0, width, third).to_image(),
        ),
        (
            "center".to_string(),
            imageops::crop_imm(&base, 0, center_y, width, third).to_image(),
        ),
        (
            "bottom".to_string(),
            imageops::crop_imm(&base, 0, height.saturating_sub(third), width, third).to_image(),
        ),
    ]
}

fn downscale_if_needed(image: RgbImage, max_dimension: u32) -> RgbImage {
    let (width, height) = image.dimensions();
    if width.max(height) <= max_dimension {
        return image;
    }

    let scale = max_dimension as f32 / width.max(height) as f32;
    let target_width = (width as f32 * scale).round().max(1.0) as u32;
    let target_height = (height as f32 * scale).round().max(1.0) as u32;
    imageops::resize(
        &image,
        target_width,
        target_height,
        imageops::FilterType::CatmullRom,
    )
}

fn estimate_line_confidence(text: &str) -> f64 {
    let length = text.chars().count().max(1) as f64;
    let alnum = text
        .chars()
        .filter(|character| character.is_ascii_alphanumeric())
        .count() as f64;
    let hyphen = text.chars().filter(|character| *character == '-').count() as f64;
    let density = ((alnum + hyphen) / length).clamp(0.0, 1.0);
    let has_letters = text
        .chars()
        .any(|character| character.is_ascii_alphabetic());
    let has_digits = text.chars().any(|character| character.is_ascii_digit());
    let mixed_bonus = if has_letters && has_digits { 15.0 } else { 0.0 };
    (55.0 + density * 25.0 + mixed_bonus).clamp(35.0, 95.0)
}

#[cfg(test)]
mod tests {
    use image::RgbImage;

    #[test]
    fn builds_crops_for_full_and_regions() {
        let image = RgbImage::new(90, 90);
        let variants = super::build_variants(image, 1600);
        let names = variants
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["full", "top", "center", "bottom"]);
    }

    #[test]
    fn line_confidence_prefers_dense_alnum_text() {
        assert!(
            super::estimate_line_confidence("AB12-CD34") > super::estimate_line_confidence("...")
        );
    }
}
