/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use tantivy::query::QueryParserError;

/// Returns an error when `query` could be nested too deep.
///
/// Tantivy handles a nested query by recursion, starting with its parser, and a stack overflow
/// aborts the process. So the text has to be checked before it is parsed.
///
/// The parser goes one level deeper only at a `(` or a `NOT`, so their total number bounds its
/// recursion. The parsed query can be a few times deeper: `(a OR b AND c)^2` has a boost, a clause
/// for `OR` and one for `AND` for a single `(`.
///
/// The nesting itself would have to be computed with the same quoting and escaping rules as in the
/// parser of tantivy, and any difference could let a query that is too deep through. The price is
/// that a flat query with too many of them is rejected too, also when they are in a quoted phrase.
pub(super) fn check_nesting(query: &str) -> Result<(), QueryParserError> {
    // The stack of a worker thread has to fit every query within this limit, see
    // `worker::STACK_SIZE`.
    const NESTING_LIMIT: usize = 500;
    let groups = query.matches('(').count();
    // The parser takes only these characters as the whitespace after an operator.
    let negations = query
        .split("NOT")
        .skip(1)
        .filter(|rest| rest.starts_with([' ', '\t', '\r', '\n']))
        .count();
    if groups + negations > NESTING_LIMIT {
        return Err(QueryParserError::UnsupportedQuery(format!(
            "a query can have at most {NESTING_LIMIT} opening parentheses and NOT operators in total"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_at_nesting_limit_is_accepted() {
        assert!(check_nesting(&"(".repeat(500)).is_ok());
        assert!(check_nesting(&"NOT ".repeat(500)).is_ok());
    }

    #[test]
    fn query_over_nesting_limit_is_rejected() {
        let err = check_nesting(&"(".repeat(501)).unwrap_err();

        assert_eq!(
            err.to_string(),
            "Unsupported query: a query can have at most 500 opening parentheses and NOT operators \
             in total"
        );
    }

    #[test]
    fn negations_with_any_whitespace_count_as_nesting() {
        for whitespace in [" ", "\t", "\r", "\n"] {
            let query = format!("NOT{whitespace}").repeat(501);

            assert!(check_nesting(&query).is_err(), "{whitespace:?}");
        }
    }

    #[test]
    fn groups_and_negations_count_together() {
        assert!(check_nesting(&"(NOT ".repeat(250)).is_ok());
        assert!(check_nesting(&"(NOT ".repeat(251)).is_err());
    }

    #[test]
    fn words_starting_with_not_do_not_count_as_nesting() {
        assert!(check_nesting(&"NOTE ".repeat(501)).is_ok());
    }
}
