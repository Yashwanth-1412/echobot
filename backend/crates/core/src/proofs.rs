use super::saturating_add;

#[kani::proof]
fn saturating_add_is_monotonic() {
    let a: u32 = kani::any();
    let b: u32 = kani::any();
    let sum = saturating_add(a, b);
    assert!(sum >= a);
    assert!(sum >= b);
}
