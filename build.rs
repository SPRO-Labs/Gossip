use std::{env, fs, path::PathBuf};

fn main() {
    println!("cargo:rerun-if-changed=migrations");
    let mut files = fs::read_dir("migrations")
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|ext| ext == "sql"))
        .collect::<Vec<_>>();
    files.sort();
    let mut source = String::from("vec![");
    for file in files {
        let (number, desc) = file
            .file_stem()
            .unwrap()
            .to_str()
            .unwrap()
            .split_once('_')
            .unwrap();
        let version = number.parse::<i64>().unwrap();
        let sql = fs::read_to_string(&file).unwrap();
        source.push_str(&format!(
            "Migration::new({version},{desc:?}.into(),MigrationType::Simple,{sql:?}.into(),false),"
        ));
    }
    source.push(']');
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("embedded.rs"),
        source,
    )
    .unwrap();
}
