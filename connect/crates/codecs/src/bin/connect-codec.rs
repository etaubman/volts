use std::io::{self, Read};

use connect_codecs::{decode_json, mutation_identity, order_schema};

fn main() {
    let mut bytes = Vec::new();
    io::stdin().read_to_end(&mut bytes).expect("stdin");
    let schema = order_schema();
    let normalized = decode_json(&schema, &bytes).expect("decode");
    let id = match &normalized.fields[0].1 {
        connect_codecs::Field::Text(text) => text.clone(),
        _ => panic!("id"),
    };
    let (mutation, identity) = mutation_identity(&schema, &normalized, &[&id]);
    println!("{} {}", hex::encode(mutation), identity);
}
