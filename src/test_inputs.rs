//! Deterministic pseudo-random cases. Each test owns its seed so failures
//! replay independently of test order, with no extra dependency.
pub(crate) struct Cases(pub u64);

impl Cases {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    pub fn below(&mut self, limit: usize) -> usize {
        self.next() as usize % limit
    }

    pub fn text(&mut self, extra: &[&str]) -> String {
        const PIECES: &[&str] = &[
            "a", "1", "中", "🙂", "e\u{301}", " ", "\t", "\n", "\r\n", "\0", "\u{2028}",
            "\u{202e}", "\u{2067}", "\u{feff}", "\"", "\\", ":", "..", "]", "{", "/stop",
        ];
        let mut text = String::new();
        for _ in 0..self.below(72) {
            match self.below(3) {
                0 if !extra.is_empty() => text.push_str(extra[self.below(extra.len())]),
                1 => text.push(char::from_u32(self.below(0x110000) as u32).unwrap_or('\u{fffd}')),
                _ => text.push_str(PIECES[self.below(PIECES.len())]),
            }
        }
        text
    }
}
