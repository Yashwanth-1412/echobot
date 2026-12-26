pub mod protocol;
pub mod reducers;
pub mod seq;

#[cfg(kani)]
mod proofs;

/// Adds two `u32` values, saturating at `u32::MAX` on overflow.
#[must_use]
pub const fn saturating_add(a: u32, b: u32) -> u32 {
    a.saturating_add(b)
}

#[cfg(test)]
mod tests {
    use super::saturating_add;

    #[test]
    fn saturating_add_clamps_at_max() {
        assert_eq!(saturating_add(2, 3), 5);
        assert_eq!(saturating_add(u32::MAX, 1), u32::MAX);
    }
}
