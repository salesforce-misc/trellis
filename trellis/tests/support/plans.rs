//! Assertions on the shape of an executed plan (`explain (analyze, costs
//! off, timing off, summary off)`'s text).

/// Each executed node's `(rows, loops)`, with its line.
fn executed(explained: &str) -> Vec<(f64, f64, &str)> {
    let number = |line: &str, label: &str| -> Option<f64> {
        let at = line.find(label)? + label.len();
        let digits: String = line[at..]
            .chars()
            .take_while(|c| c.is_ascii_digit() || *c == '.')
            .collect();
        digits.parse().ok()
    };
    explained
        .lines()
        .filter_map(|line| Some((number(line, "rows=")?, number(line, "loops=")?, line)))
        .collect()
}

/// Asserts a page of `limit` keys read no more than a few pages' worth of
/// rows at any node, and ran no node more than `limit` times: its cost is
/// bounded by the page, not by the rows past its cursor.
pub fn assert_page_bounded(explained: &str, limit: i64) {
    let limit = limit as f64;
    let nodes = executed(explained);
    assert!(!nodes.is_empty(), "no executed node in\n{explained}");
    for (rows, loops, line) in nodes {
        assert!(
            loops <= limit,
            "a node runs {loops} times, past the page's {limit}: {line}\n{explained}"
        );
        assert!(
            rows * loops <= 4.0 * limit,
            "a node reads {} rows, past a few pages of {limit}: {line}\n{explained}",
            rows * loops
        );
    }
}

/// Asserts every executed scan of `cte` ran once: its rows are read in one
/// pass (a hash, say), not once per row of another input.
pub fn assert_read_once(explained: &str, cte: &str) {
    let scans: Vec<(f64, f64, &str)> = executed(explained)
        .into_iter()
        .filter(|(_, _, line)| line.contains(&format!("CTE Scan on {cte} ")))
        .collect();
    assert!(!scans.is_empty(), "no scan of {cte} in\n{explained}");
    for (rows, loops, line) in scans {
        assert!(
            loops <= 1.0 || rows == 0.0,
            "{cte} is read {loops} times: {line}\n{explained}"
        );
    }
}
