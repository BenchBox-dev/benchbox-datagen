//! Dictionary files as PDGF reads them: one entry per line.

use super::dicts_gen::Dict;

impl Dict {
    /// The entries of the dictionary, split like `BufferedReader.readLine`: a line ends at
    /// `\n`, `\r` or `\r\n`, and a final line without a terminator still counts. The
    /// shipped dictionaries used so far are ASCII.
    pub(super) fn lines(self) -> Result<Vec<&'static str>, String> {
        let text = std::str::from_utf8(self.bytes())
            .map_err(|e| format!("dictionary {self:?} is not UTF-8: {e}"))?;
        Ok(read_lines(text))
    }
}

fn read_lines(text: &str) -> Vec<&str> {
    let bytes = text.as_bytes();
    let mut lines = Vec::new();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\n' => {
                lines.push(&text[start..i]);
                i += 1;
                start = i;
            }
            b'\r' => {
                lines.push(&text[start..i]);
                i += if bytes.get(i + 1) == Some(&b'\n') {
                    2
                } else {
                    1
                };
                start = i;
            }
            _ => i += 1,
        }
    }
    if start < bytes.len() {
        lines.push(&text[start..]);
    }
    lines
}

#[cfg(test)]
mod tests {
    use super::read_lines;

    #[test]
    fn lines_split_like_read_line() {
        assert_eq!(read_lines("a\r\nb\nc\rd"), ["a", "b", "c", "d"]);
        assert_eq!(read_lines("a\n"), ["a"]);
        assert_eq!(read_lines("a\n\nb"), ["a", "", "b"]);
        assert!(read_lines("").is_empty());
    }
}
