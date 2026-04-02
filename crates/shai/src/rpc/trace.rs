use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Trace {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
}

impl Default for Trace {
    fn default() -> Self {
        Self::none()
    }
}

impl Trace {
    pub const fn none() -> Self {
        Self { trace_id: [0; 16], span_id: [0; 8] }
    }

    #[inline(always)]
    pub const fn is_none(&self) -> bool {
        u128::from_ne_bytes(self.trace_id) == 0 && u64::from_ne_bytes(self.span_id) == 0
    }

    #[inline]
    pub fn to_bytes(self) -> [u8; 24] {
        let mut buf = [0u8; 24];
        buf[0..16].copy_from_slice(&self.trace_id);
        buf[16..24].copy_from_slice(&self.span_id);
        buf
    }
}

impl fmt::Display for Trace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_none() {
            return f.write_str("none");
        }

        for byte in self.trace_id {
            write!(f, "{:02x}", byte)?;
        }
        f.write_str("-")?;
        for byte in self.span_id {
            write!(f, "{:02x}", byte)?;
        }

        Ok(())
    }
}
