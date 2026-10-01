//! Where an asset lives: a URI template (`s3://lake/orders/{partition}/`)
//! whose only variable is `{partition}`. Declared by the asset's producer
//! (a DAG's `outputs:`, or an asset file), it is part of the asset's
//! claim: no two assets may claim overlapping locations. A task learns its
//! inputs' and outputs' locations, resolved for its run, from
//! `$SEWERS_CONTEXT`. See `docs/design/no-ghosts.md`.

/// The one variable a location may use.
pub const PARTITION: &str = "{partition}";

/// Checks a location: a URI (`scheme://…`) or an absolute path, using no
/// variable but `{partition}`, and that only when the asset is
/// `partitioned`.
pub fn check(location: &str, partitioned: bool) -> Result<(), String> {
    if location.is_empty() {
        return Err("a location must not be empty".into());
    }
    let uri = location.split_once("://").is_some_and(|(scheme, _)| {
        scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "+.-".contains(c))
    });
    if !uri && !location.starts_with('/') {
        return Err(format!(
            "`{location}` is neither a URI (`scheme://…`) nor an absolute path"
        ));
    }
    let mut rest = location;
    while let Some(i) = rest.find(['{', '}']) {
        if rest[i..].starts_with('}') {
            return Err(format!("`{location}` has a `}}` without its `{{`"));
        }
        let Some(len) = rest[i..].find('}') else {
            return Err(format!("`{location}` has a `{{` that is never closed"));
        };
        let var = &rest[i..i + len + 1];
        if var[1..].contains('{') {
            return Err(format!("`{location}` has a `{{` that is never closed"));
        }
        if var != PARTITION {
            return Err(format!(
                "`{var}` is not a variable a location can use (only `{PARTITION}`)"
            ));
        }
        if !partitioned {
            return Err(format!(
                "`{location}` uses `{PARTITION}`, but the asset is not partitioned"
            ));
        }
        rest = &rest[i + len + 1..];
    }
    Ok(())
}

/// `location` for one partition (`{partition}` replaced by its key).
pub fn resolve(location: &str, partition: Option<&str>) -> String {
    match partition {
        Some(key) => location.replace(PARTITION, key),
        None => location.to_owned(),
    }
}

/// Whether two locations can name the same data: one's fixed part (up to
/// its first variable) is the other's, or a parent of it, path segment
/// by path segment (`s3://lake/orders` and `s3://lake/orders/2026/`, not
/// `s3://lake/orders_v2/`).
pub fn overlap(a: &str, b: &str) -> bool {
    contains(a, b) || contains(b, a)
}

/// Whether what `outer` can name includes something `inner` can.
fn contains(outer: &str, inner: &str) -> bool {
    let (outer_fixed, outer_varies) = fixed(outer);
    let (inner_fixed, _) = fixed(inner);
    if outer_varies && !outer_fixed.ends_with('/') {
        // The variable goes on in the middle of a path segment
        // (`dt={partition}`): any continuation of it is in.
        return inner_fixed.starts_with(outer_fixed);
    }
    let (o, i) = (
        outer_fixed.trim_end_matches('/'),
        inner_fixed.trim_end_matches('/'),
    );
    i == o || i.strip_prefix(o).is_some_and(|rest| rest.starts_with('/'))
}

/// A location's part before its first variable, and whether it has one.
fn fixed(location: &str) -> (&str, bool) {
    match location.find('{') {
        Some(i) => (&location[..i], true),
        None => (location, false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locations_are_uris_or_absolute_paths_with_only_the_partition_variable() {
        for ok in [
            "s3://lake/orders/",
            "s3://lake/orders/{partition}/",
            "gs://b/x/dt={partition}/part.parquet",
            "postgres://warehouse/analytics.orders",
            "/data/orders/{partition}",
        ] {
            assert_eq!(check(ok, true), Ok(()), "{ok}");
        }
        for (bad, needle) in [
            ("", "empty"),
            ("orders/{partition}", "absolute"),
            ("s3://lake/{date}/", "{date}"),
            ("s3://lake/{partition/", "{"),
            ("s3://lake/partition}/", "}"),
        ] {
            let err = check(bad, true).unwrap_err();
            assert!(err.contains(needle), "{bad}: {err}");
        }
        // Only partitioned assets have partitions to name.
        let err = check("s3://lake/{partition}/", false).unwrap_err();
        assert!(err.contains("not partitioned"), "{err}");
        assert_eq!(check("s3://lake/orders/", false), Ok(()));
    }

    #[test]
    fn a_location_resolves_for_a_partition() {
        assert_eq!(
            resolve("s3://lake/orders/dt={partition}/", Some("2026-09-24")),
            "s3://lake/orders/dt=2026-09-24/"
        );
        assert_eq!(resolve("s3://lake/fx/", None), "s3://lake/fx/");
        assert_eq!(
            resolve("s3://lake/fx/", Some("2026-09-24")),
            "s3://lake/fx/"
        );
    }

    #[test]
    fn locations_overlap_when_one_contains_the_other() {
        let yes = [
            ("s3://lake/orders/", "s3://lake/orders"),
            ("s3://lake/orders/", "s3://lake/orders/2026/x.parquet"),
            (
                "s3://lake/orders/{partition}/",
                "s3://lake/orders/2026-09-24/",
            ),
            ("s3://lake/orders/{partition}/", "s3://lake/orders/totals/"),
            ("s3://lake/", "s3://lake/orders/{partition}/"),
            ("/data/x/{partition}", "/data/x/{partition}"),
            ("gs://b/x/dt={partition}", "gs://b/x/dt=2026-09-24/"),
            ("gs://b/x/", "gs://b/x/dt={partition}"),
        ];
        for (a, b) in yes {
            assert!(overlap(a, b) && overlap(b, a), "{a} / {b}");
        }
        let no = [
            ("s3://lake/orders/", "s3://lake/orders_v2/"),
            ("s3://lake/orders/", "s3://lake/customers/"),
            ("s3://lake/orders/", "gs://lake/orders/"),
            ("s3://a/x/{partition}/", "s3://b/x/{partition}/"),
            (
                "postgres://w/analytics.orders",
                "postgres://w/analytics.order_items",
            ),
            ("gs://b/x/dt={partition}", "gs://b/x/d"),
        ];
        for (a, b) in no {
            assert!(!overlap(a, b) && !overlap(b, a), "{a} / {b}");
        }
    }
}
