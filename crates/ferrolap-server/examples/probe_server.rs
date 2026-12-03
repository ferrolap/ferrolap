//! 探测与资源测量用的前台入口，供本地测试使用，不是发布入口。
//! 沿用 ferrolapd 的生产装配路径和系统分配器，未引入 jemalloc。

use std::io::{self, Write};
use std::path::PathBuf;

use ferrolap_common::Config;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let flag = args.next();
    let path = args.next().map(PathBuf::from);
    let Some(path) =
        path.filter(|_| flag.as_deref() == Some("--config".as_ref()) && args.next().is_none())
    else {
        return Err("用法: probe_server --config <path>".into());
    };
    let config = Config::load_path(&path)?;
    let server = ferrolap_server::run_with(Some(&path))?;
    let addr = server.listen(&config)?;
    let result = (|| {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "listening {addr}")?;
        stdout.flush()?;
        drop(stdout);
        io::copy(&mut io::stdin().lock(), &mut io::sink())
    })();
    server.close();
    result?;
    Ok(())
}
