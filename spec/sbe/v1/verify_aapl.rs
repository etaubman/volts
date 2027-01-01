//! Standalone generated-code cross-check, independent of the broker adapter.
use io_volts_example::message_header_codec::MessageHeaderDecoder;
use io_volts_example::quote_codec::{QuoteDecoder, QuoteEncoder};
use io_volts_example::{ReadBuf, WriteBuf};

fn main() {
    let supplied = include_bytes!("provisional/quote.sbe");
    let java = std::fs::read(std::env::args_os().nth(1).expect("Java body")).unwrap();
    assert_eq!(java, supplied);
    let header = MessageHeaderDecoder::default().wrap(ReadBuf::new(&java), 0);
    assert_eq!(
        (
            header.block_length(),
            header.template_id(),
            header.schema_id(),
            header.version()
        ),
        (32, 1, 71, 0)
    );
    let row = QuoteDecoder::default().header(header, 0);
    assert_eq!(row.symbol(), *b"AAPL\0\0\0\0");
    assert_eq!(row.bid(), 100_250_000);
    assert_eq!(row.ask(), 100_270_000);
    assert_eq!(row.event_time(), 9_007_199_254_740_993);
    let mut output = [0u8; 40];
    let mut writer = QuoteEncoder::default()
        .wrap(WriteBuf::new(&mut output), 8)
        .header(0)
        .parent()
        .unwrap();
    writer.symbol_zero_padded(b"AAPL");
    writer.bid(100_250_000);
    writer.ask(100_270_000);
    writer.event_time(9_007_199_254_740_993);
    assert_eq!(output, *supplied);
    println!("Generated Rust AAPL codec verified all 40 bytes");
}
