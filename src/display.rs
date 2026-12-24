pub fn visible_text(text: &str) -> String {
    text.chars()
        .filter_map(|character| match character {
            '\u{2028}' | '\u{2029}' => Some(' '),
            control if control.is_control() && control.is_whitespace() => Some(' '),
            control if control.is_control() => None,
            '\u{061c}'
            | '\u{200e}'..='\u{200f}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2066}'..='\u{2069}' => None,
            printable => Some(printable),
        })
        .collect()
}
