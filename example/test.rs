use std::sync::Arc;
use anyhow;
use whatsapp_rust_wrapper::{WhatsAppClient, WhatsappEvent,qrcode_to_unicode};

fn spawn_bot() -> anyhow::Result<()> {
    let bot = Arc::new(WhatsAppClient::spawn("database")?);
    let bot_clone = bot.clone();
    bot.listen(move |event| match event {
        WhatsappEvent::Message(message_info) => {
            match message_info.message_type {
                whatsapp_rust_wrapper::MsgType::New => {
                    let msg = message_info.message;
                    let message_id = message_info.message_id;
                    let sender = message_info.sender;
                    let timestamp = message_info.timestamp;
                }
                whatsapp_rust_wrapper::MsgType::Edited => {}
                whatsapp_rust_wrapper::MsgType::Deleted => {}
            }
            // "#image" => {
            //     let image_data = std::fs::read("image.png").unwrap();
            //     _ = bot_clone.send_image(
            //         WhatsAppClient::to_jid(&message_info.sender, message_info.is_group),
            //         image_data,
            //         "image/png",
            //         Some("Hello".into()),
            //     )
            // }
            // _ => {
            //     _ = bot_clone.send_text(
            //         WhatsAppClient::to_jid(&message_info.sender, message_info.is_group),
            //         "What",
            //     );
            // }
        }

        WhatsappEvent::QRCode(qrcode_info) => {
            eprintln!("📱 QR Code (Attempt {}):", qrcode_info.attempt);
            match qrcode_to_unicode(&qrcode_info.code) {
                Ok(qr) => {
                    println!("{}", qr);
                }
                Err(e) => {
                    eprintln!("Error parsing qrcode: {}", e)
                }
            }
        }
        _ => {}
    })?;
    Ok(())
}
fn main()->anyhow::Result<()>{
	spawn_bot()?;
	loop{
		std::thread::spawn(||{
			std::thread::sleep(std::time::Duration::from_secs(10));
		});
	}
	Ok(())
}
