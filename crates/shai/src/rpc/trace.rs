use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Trace(pub [u8; 16]);

impl Default for Trace {
    fn default() -> Self {
        Self::none()
    }
}

impl Trace {
    pub const fn new(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub const fn none() -> Self {
        Self([0; 16])
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }

    #[cfg(feature = "uuid")]
    pub fn uuid() -> Self {
        Self(uuid::Uuid::new_v4().into_bytes())
    }
}

impl fmt::Display for Trace {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 == [0; 16] {
            return fmt.write_str("none");
        }

        let [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p] = self.0;
        write!(
            fmt,
            "{a:02x}{b:02x}{c:02x}{d:02x}-{e:02x}{f:02x}-{g:02x}{h:02x}-{i:02x}{j:02x}-{k:02x}{l:02x}{m:02x}{n:02x}{o:02x}{p:02x}",
        )
    }
}
