use risingwave_sqlparser::parser::Parser;
use std::fmt::Write as _;
use std::hint::black_box;
use std::io::{self, BufRead, BufWriter, Write};
use std::time::Instant;

fn bench(depth: usize) {
    assert!(matches!(depth, 16 | 20 | 40));
    let mut sql = "SELECT 1".to_owned();
    for _ in 0..depth {
        sql = format!("SELECT * FROM (({sql}) AS d CROSS JOIN t)");
    }
    assert_eq!(sql.len(), 8 + depth * 36);
    // Warm up and verify the query round trip outside the timed region.
    let expected = Parser::parse_sql(&sql).unwrap();
    assert_eq!(expected.len(), 1);
    assert_eq!(expected[0].to_string(), sql);
    let mut times = Vec::new();
    for _ in 0..5 {
        let begin = Instant::now();
        let parsed = Parser::parse_sql(black_box(&sql)).unwrap();
        let ns = begin.elapsed().as_nanos();
        assert_eq!(parsed, expected);
        times.push(ns);
    }
    let mut sorted = times.clone();
    sorted.sort_unstable();
    println!("depth={depth} chars={} median_ns={} samples_ns={times:?}", sql.len(), sorted[2]);
}

fn compare() -> io::Result<()> {
    let mut output = BufWriter::new(io::stdout().lock());
    let mut record = String::new();
    for (id, line) in io::stdin().lock().lines().enumerate() {
        let sql = line?;
        match Parser::parse_sql(&sql) {
            Ok(stmts) => {
                assert_eq!(stmts.len(), 1);
                record.clear();
                write!(&mut record, "{stmts:?}").unwrap();
                assert!(!record.contains('\n'));
                writeln!(output, "{id}\tOK\t{record}")?;
            }
            Err(_) => writeln!(output, "{id}\tERR")?,
        }
    }
    output.flush()
}

fn main() {
    let arg = std::env::args().nth(1).unwrap();
    if arg == "compare" {
        compare().unwrap();
    } else {
        bench(arg.parse().unwrap());
    }
}
