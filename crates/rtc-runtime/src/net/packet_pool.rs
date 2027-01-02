//! Reuse small datagram allocations on each worker without synchronizing
//! socket readers with room tasks. At most 64 KiB of payload per worker.
use std::cell::RefCell;

const MAX_SIZE: usize = 2048;
const LIMIT: usize = 32;
thread_local! {
    static FREE: RefCell<Vec<Vec<u8>>> = const { RefCell::new(Vec::new()) };
}

pub(super) fn copy_packet(bytes: &[u8]) -> Vec<u8> {
    if bytes.len() > MAX_SIZE {
        return bytes.to_vec();
    }
    let mut packet = FREE.with_borrow_mut(Vec::pop).unwrap_or_default();
    packet.extend_from_slice(bytes);
    packet
}

pub(crate) fn recycle(mut packet: Vec<u8>) {
    if packet.capacity() == 0 || packet.capacity() > MAX_SIZE {
        return;
    }
    packet.clear();
    FREE.with_borrow_mut(|pool| {
        if pool.len() < LIMIT {
            pool.push(packet);
        }
    });
}

#[test]
fn reuse_is_bounded_and_preserves_packet_lengths() {
    FREE.with_borrow_mut(Vec::clear);
    let old = copy_packet(&[77; 1500]);
    let ptr = old.as_ptr();
    recycle(old);
    let next = copy_packet(&[1, 2]);
    assert_eq!(next.as_ptr(), ptr);
    assert_eq!(next, [1, 2]);
    let jumbo = copy_packet(&[4; 65507]);
    assert_eq!(jumbo, [4; 65507]);
    recycle(jumbo);
    assert_eq!(FREE.with_borrow(Vec::len), 0);
    for _ in 0..LIMIT + 1 {
        recycle(vec![7; MAX_SIZE]);
    }
    assert_eq!(FREE.with_borrow(Vec::len), LIMIT);
}
