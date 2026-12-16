use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use daedalus_abi::{ForeignInterfaces, foreign_interface, provide_foreign};
use daedalus_types::{SpaceIndex, TypeIndex};
use daedalus_value::Value;
use daedalus_value::foreign::*;

foreign_interface! {
    interface Sized32("test:sized", version = 1);
    struct SizedTable {
        size: extern "C" fn(*const core::ffi::c_void) -> u32,
    }
}

foreign_interface! {
    interface Other("test:other", version = 1);
    struct OtherTable {
        size: extern "C" fn(*const core::ffi::c_void) -> u32,
    }
}

struct Thing {
    size: u32,
    drops: Arc<AtomicUsize>,
}

impl Drop for Thing {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

extern "C" fn thing_size(_: *const core::ffi::c_void) -> u32 {
    77
}

static TABLE: SizedTable = SizedTable { size: thing_size };

provide_foreign!(Thing: Sized32 = &TABLE);

fn thing() -> (ForeignHandle, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let owner = Arc::new(Thing {
        size: 9,
        drops: drops.clone(),
    });
    assert_eq!(owner.size, 9);
    (ForeignHandle::from_arc::<Thing, Sized32>(owner), drops)
}

#[test]
fn a_view_checks_the_interface() {
    let (handle, _) = thing();
    let view = handle.view::<Sized32>().unwrap();
    assert_eq!((view.vtable().size)(view.data()), 77);
    let mismatch = handle.view::<Other>().unwrap_err();
    assert_eq!(mismatch.found.key(), "test:sized");
    assert_eq!(mismatch.expected.key(), "test:other");
}

#[test]
fn interfaces_compare_by_content() {
    let a = ForeignInterfaceInfo::new("k", 1, "f: u32;", 8, 8);
    let spaced = ForeignInterfaceInfo::new("k", 1, " f:  u32 ; ", 8, 8);
    assert_eq!(
        a, spaced,
        "whitespace in the signature doesn't change the hash"
    );
    assert_ne!(a, ForeignInterfaceInfo::new("k", 2, "f: u32;", 8, 8));
    assert_ne!(a, ForeignInterfaceInfo::new("j", 1, "f: u32;", 8, 8));
    assert_ne!(a, ForeignInterfaceInfo::new("k", 1, "f: u32;", 16, 8));
    assert_ne!(a, ForeignInterfaceInfo::new("k", 1, "g: u32;", 8, 8));
}

#[test]
fn layout_hash_is_pinned() {
    assert_eq!(foreign_layout_hash("", 0, 0), 0x88201fb960ff6465);
}

#[test]
fn a_value_owned_through_a_handle_is_released_exactly_once() {
    let (handle, drops) = thing();
    let a = Value::foreign(TypeIndex(1), SpaceIndex(2), handle);
    let b = a.clone_inline();
    assert!(b.foreign_handle().unwrap().view::<Sized32>().is_ok());
    drop(a);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(b);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn cloned_handles_each_hold_a_reference() {
    let (handle, drops) = thing();
    let second = handle.clone();
    drop(handle);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    assert!(second.view::<Sized32>().is_ok());
    drop(second);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn a_plain_value_has_no_handle() {
    let v = Value {
        ty: TypeIndex(0),
        space: SpaceIndex(0),
        owner: daedalus_value::Owner::Static(b"x"),
    };
    assert!(v.foreign_handle().is_none());
}

#[test]
fn the_cell_owner_words_are_the_abi_s() {
    use daedalus_value::OwnerKind;
    assert_eq!(OwnerKind::Handed as u32, daedalus_abi::OWNER_HANDED);
    assert_eq!(OwnerKind::Foreign as u32, daedalus_abi::OWNER_FOREIGN);
}

#[test]
fn a_foreign_value_is_its_own_kind_of_cell() {
    let (handle, _) = thing();
    let value = Value::foreign(TypeIndex(1), SpaceIndex(2), handle);
    assert_eq!(value.owner.kind(), daedalus_value::OwnerKind::Foreign);
}

foreign_interface! {
    interface Third("test:third", version = 1);
    struct ThirdTable {
        size: extern "C" fn(*const core::ffi::c_void) -> u32,
    }
}

/// What a handle of several interfaces owns.
struct Many {
    drops: Arc<AtomicUsize>,
}

impl Drop for Many {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
    }
}

extern "C" fn many_other(_: *const core::ffi::c_void) -> u32 {
    5
}

/// Named as the macro's own statics could be: a caller's table is its own, whatever its name
/// (the set's `Sized32` table is the one-interface handle's `TABLE`).
static ENTRIES: OtherTable = OtherTable { size: many_other };

daedalus_abi::provide_foreign_set!(Many: [Sized32 = &TABLE, Other = &ENTRIES]);

fn many() -> (ForeignHandle, Arc<AtomicUsize>) {
    let drops = Arc::new(AtomicUsize::new(0));
    let handle = ForeignHandle::from_arc_set(Arc::new(Many {
        drops: drops.clone(),
    }));
    (handle, drops)
}

#[test]
fn one_handle_offers_several_interfaces_and_views_each() {
    let (handle, _) = many();
    assert_eq!(handle.interface().key(), "daedalus:interfaces");
    let sized = handle.view::<Sized32>().expect("the first it offers");
    assert_eq!((sized.vtable().size)(sized.data()), 77);
    let other = handle.view::<Other>().expect("the second it offers");
    assert_eq!((other.vtable().size)(other.data()), 5);
    assert_eq!(sized.data(), other.data(), "one value behind both");
    assert!(
        handle.view::<ForeignInterfaces>().is_ok(),
        "its own interface, first"
    );
}

#[test]
fn an_interface_a_set_does_not_offer_is_refused_naming_both() {
    let (handle, _) = many();
    let words = handle.view::<Third>().expect_err("not offered").to_string();
    assert!(
        words.contains("test:third") && words.contains("daedalus:interfaces"),
        "{words}"
    );
}

#[test]
fn a_handle_of_several_interfaces_is_one_owner_released_once() {
    let (handle, drops) = many();
    let copy = handle.clone();
    drop(handle);
    assert_eq!(drops.load(Ordering::SeqCst), 0);
    drop(copy);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn a_handle_of_one_interface_offers_no_other() {
    let (handle, _) = thing();
    assert!(handle.view::<Sized32>().is_ok());
    assert!(
        handle.view::<Other>().is_err(),
        "a lone interface is not a set"
    );
}
