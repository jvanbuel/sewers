//! Task types as plugins: executables named `sewers-runner-<type>` that
//! speak the [`protocol`] over stdin and stdout. The scheduler finds them in
//! its plugin directories and runs them with [`PluginRunner`], so a new
//! kind of task needs no change to sewers itself.

pub mod protocol;

#[cfg(feature = "host")]
mod host;
#[cfg(feature = "host")]
pub mod remote;

#[cfg(feature = "host")]
pub use host::{PluginError, PluginRunner, discover};
