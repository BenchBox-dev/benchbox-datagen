use std::io::{self, Write};

use flate2::write::GzEncoder;

use crate::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextCodec {
    Gzip,
    Zstd,
}

impl TextCodec {
    pub fn name(self) -> &'static str {
        match self {
            TextCodec::Gzip => "gzip",
            TextCodec::Zstd => "zstd",
        }
    }

    pub fn extension(self) -> &'static str {
        match self {
            TextCodec::Gzip => "gz",
            TextCodec::Zstd => "zst",
        }
    }

    pub fn default_level(self) -> i32 {
        match self {
            TextCodec::Gzip => 6,
            TextCodec::Zstd => zstd::DEFAULT_COMPRESSION_LEVEL,
        }
    }

    pub fn levels(self) -> (i32, i32) {
        match self {
            TextCodec::Gzip => (0, 9),
            TextCodec::Zstd => {
                let range = zstd::compression_level_range();
                (*range.start(), *range.end())
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TextCompression {
    codec: TextCodec,
    level: i32,
}

impl TextCompression {
    pub fn new(codec: TextCodec, level: Option<i32>) -> Result<Self, Error> {
        let level = level.unwrap_or_else(|| codec.default_level());
        let (min, max) = codec.levels();
        if (min..=max).contains(&level) {
            Ok(Self { codec, level })
        } else {
            Err(Error::InvalidCompressionLevel {
                codec: codec.name(),
                level,
                min,
                max,
            })
        }
    }

    /// Compresses `bytes` as one self-contained gzip member or zstd frame; concatenated members decode to the
    /// concatenation of their inputs.
    pub fn compress_member(self, bytes: &[u8]) -> io::Result<Vec<u8>> {
        match self.codec {
            TextCodec::Gzip => {
                let mut encoder = GzEncoder::new(
                    Vec::with_capacity(bytes.len() / 3),
                    flate2::Compression::new(self.level as u32),
                );
                encoder.write_all(bytes)?;
                encoder.finish()
            }
            TextCodec::Zstd => zstd::bulk::compress(bytes, self.level),
        }
    }

    pub fn codec(self) -> TextCodec {
        self.codec
    }

    pub fn level(self) -> i32 {
        self.level
    }
}

/// Streams delimited text to `W`, compressing it on the way when asked; nothing is staged uncompressed.
pub enum TextEncoder<W: Write> {
    Plain(W),
    Gzip(GzEncoder<W>),
    Zstd(zstd::Encoder<'static, W>),
}

impl<W: Write> TextEncoder<W> {
    pub fn new(inner: W, compression: Option<TextCompression>) -> io::Result<Self> {
        Ok(match compression {
            None => Self::Plain(inner),
            Some(TextCompression {
                codec: TextCodec::Gzip,
                level,
            }) => Self::Gzip(GzEncoder::new(
                inner,
                flate2::Compression::new(level as u32),
            )),
            Some(TextCompression {
                codec: TextCodec::Zstd,
                level,
            }) => Self::Zstd(zstd::Encoder::new(inner, level)?),
        })
    }

    /// Writes the compression trailer, flushes, and returns the destination.
    pub fn finish(self) -> io::Result<W> {
        let mut inner = match self {
            Self::Plain(inner) => inner,
            Self::Gzip(encoder) => encoder.finish()?,
            Self::Zstd(encoder) => encoder.finish()?,
        };
        inner.flush()?;
        Ok(inner)
    }
}

impl<W: Write> Write for TextEncoder<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Plain(inner) => inner.write(buf),
            Self::Gzip(encoder) => encoder.write(buf),
            Self::Zstd(encoder) => encoder.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Plain(inner) => inner.flush(),
            Self::Gzip(encoder) => encoder.flush(),
            Self::Zstd(encoder) => encoder.flush(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    fn decode(codec: TextCodec, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        let read = match codec {
            TextCodec::Gzip => flate2::read::MultiGzDecoder::new(bytes).read_to_end(&mut out),
            TextCodec::Zstd => zstd::Decoder::new(bytes).unwrap().read_to_end(&mut out),
        };
        read.unwrap();
        out
    }

    #[test]
    fn every_codec_and_level_round_trips() {
        let text: Vec<u8> = (0..5000)
            .flat_map(|row| format!("{row}|name {}|\n", row % 7).into_bytes())
            .collect();
        for codec in [TextCodec::Gzip, TextCodec::Zstd] {
            let (min, max) = codec.levels();
            for level in [min.max(1), codec.default_level(), max] {
                let compression = TextCompression::new(codec, Some(level)).unwrap();
                let mut encoder = TextEncoder::new(Vec::new(), Some(compression)).unwrap();
                for piece in text.chunks(777) {
                    encoder.write_all(piece).unwrap();
                }
                let bytes = encoder.finish().unwrap();
                assert!(bytes.len() < text.len() / 2, "{codec:?} {level}");
                assert_eq!(decode(codec, &bytes), text, "{codec:?} {level}");
            }
        }
    }

    #[test]
    fn concatenated_members_decode_to_the_concatenated_text() {
        let pieces: Vec<Vec<u8>> = (0..4)
            .map(|piece| {
                format!("{piece}|row|\n")
                    .repeat(500 * (piece + 1))
                    .into_bytes()
            })
            .collect();
        for codec in [TextCodec::Gzip, TextCodec::Zstd] {
            let compression = TextCompression::new(codec, None).unwrap();
            let packed: Vec<u8> = pieces
                .iter()
                .flat_map(|piece| compression.compress_member(piece).unwrap())
                .collect();
            assert_eq!(decode(codec, &packed), pieces.concat(), "{codec:?}");
        }
    }

    #[test]
    fn levels_outside_the_codec_range_are_rejected() {
        assert!(matches!(
            TextCompression::new(TextCodec::Gzip, Some(10)),
            Err(Error::InvalidCompressionLevel {
                codec: "gzip",
                level: 10,
                min: 0,
                max: 9
            })
        ));
        assert!(TextCompression::new(TextCodec::Zstd, Some(23)).is_err());
        assert!(TextCompression::new(TextCodec::Zstd, Some(22)).is_ok());
    }

    struct Dribble(Vec<u8>);

    impl Write for Dribble {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let take = buf.len().min(3);
            self.0.extend_from_slice(&buf[..take]);
            Ok(take)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn plain_output_reports_only_what_the_destination_accepted() {
        let mut encoder = TextEncoder::new(Dribble(Vec::new()), None).unwrap();
        assert_eq!(encoder.write(b"abcdefgh").unwrap(), 3);
        encoder.write_all(b"defgh").unwrap();
        assert_eq!(encoder.finish().unwrap().0, b"abcdefgh");
    }

    #[test]
    fn compressed_output_survives_a_destination_that_accepts_few_bytes() {
        let text = b"1|a|\n2|b|\n".repeat(2000);
        for codec in [TextCodec::Gzip, TextCodec::Zstd] {
            let compression = TextCompression::new(codec, None).unwrap();
            let mut encoder = TextEncoder::new(Dribble(Vec::new()), Some(compression)).unwrap();
            encoder.write_all(&text).unwrap();
            assert_eq!(decode(codec, &encoder.finish().unwrap().0), text);
        }
    }
}
