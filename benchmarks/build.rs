use std::{env, fmt::Write, fs, io, path::PathBuf};

fn main() -> io::Result<()> {
	// Measure the library itself at each shard count without exposing a benchmark API.
	let source_path = "../src/lib.rs";
	println!("cargo::rerun-if-changed={source_path}");
	let source = fs::read_to_string(source_path)?;
	let declaration = "const SHARDS: usize = 32;";
	assert_eq!(
		source.matches(declaration).count(),
		1,
		"expected the 32-shard default in {source_path}"
	);

	let out_dir = PathBuf::from(env::var_os("OUT_DIR").unwrap());
	let mut modules = String::new();
	for count in [1, 2, 4, 8, 16] {
		let path = out_dir.join(format!("shards{count}.rs"));
		fs::write(
			&path,
			source.replace(declaration, &format!("const SHARDS: usize = {count};")),
		)?;
		if count == 1 {
			modules.push_str("#[allow(clippy::modulo_one)]\n");
		}
		writeln!(modules, "#[path = {path:?}] pub mod shards{count};").unwrap();
	}
	fs::write(out_dir.join("shard_variants.rs"), modules)
}
