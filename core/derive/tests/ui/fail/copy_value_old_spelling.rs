use daedalus_derive::Type;

#[derive(Type)]
#[r#type(copy = "refused")]
pub struct Ticket(pub u32);

fn main() {}
