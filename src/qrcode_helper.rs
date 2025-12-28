#![allow(unused)]
use anyhow::Result;
use image::{ImageEncoder, Luma};
use qrcode::QrCode;
use qrcode::render::unicode;
pub fn qrcode_to_unicode(qr_data: &str) -> Result<String> {
    let code = QrCode::new(qr_data)?;
    let image = code
        .render::<unicode::Dense1x2>()
        .dark_color(unicode::Dense1x2::Light)
        .light_color(unicode::Dense1x2::Dark)
        .build();
    Ok(image)
}

pub fn qrcode_to_base64(qr_data: &str) -> Result<String> {
    let code = QrCode::new(qr_data)?;
    let img = code.render::<Luma<u8>>().build();
    let mut png_data = Vec::new();
    let encoder = image::codecs::png::PngEncoder::new(&mut png_data);
    encoder.write_image(
        img.as_raw(),
        img.width(),
        img.height(),
        image::ExtendedColorType::L8,
    )?;

    // Encode to base64
    let base64 = base64_encode(&png_data);
    Ok(format!("data:image/png;base64,{}", base64))
}

fn base64_encode(data: &[u8]) -> String {
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut result = String::new();

    for chunk in data.chunks(3) {
        let mut buf = [0u8; 3];
        for (i, &byte) in chunk.iter().enumerate() {
            buf[i] = byte;
        }

        let b1 = (buf[0] >> 2) as usize;
        let b2 = (((buf[0] & 0x03) << 4) | (buf[1] >> 4)) as usize;
        let b3 = (((buf[1] & 0x0f) << 2) | (buf[2] >> 6)) as usize;
        let b4 = (buf[2] & 0x3f) as usize;

        result.push(CHARSET[b1] as char);
        result.push(CHARSET[b2] as char);

        if chunk.len() > 1 {
            result.push(CHARSET[b3] as char);
        } else {
            result.push('=');
        }

        if chunk.len() > 2 {
            result.push(CHARSET[b4] as char);
        } else {
            result.push('=');
        }
    }

    result
}
