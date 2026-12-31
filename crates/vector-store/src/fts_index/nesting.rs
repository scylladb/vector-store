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
/// The parser goes one level deeper only at a `(` or a `NOT`. After a `NOT` it takes a single term,
/// group or another `NOT`, so a `NOT` that does not follow another one adds at most one level for
/// each group, plus one for a term. Only repeated ones, as in `NOT NOT a`, have to be counted, and
/// then the depth is at most twice the total number plus one. That also keeps a single `NOT` at the
/// end of a word or in a phrase out of the count.
///
/// The parsed query can be a few times deeper than the groups: `(a OR b AND c)^2` has a boost, a
/// clause for `OR` and one for `AND` for a single `(`.
///
/// The nesting itself would have to be computed with the same quoting and escaping rules as in the
/// parser of tantivy, and any difference could let a query that is too deep through. The price is
/// that a flat query with too many groups is rejected too, also when they are in a quoted phrase.
pub(super) fn check_nesting(query: &str) -> Result<(), QueryParserError> {
    // The stack of a worker thread has to fit every query within this limit, see
    // `worker::STACK_SIZE`.
    const NESTING_LIMIT: usize = 500;
    let groups = query.matches('(').count();
    let negations = query
        .match_indices("NOT")
        .filter(|(start, _)| follows_not(&query[..*start]))
        .count();
    if groups + negations > NESTING_LIMIT {
        return Err(QueryParserError::UnsupportedQuery(format!(
            "a query can have at most {NESTING_LIMIT} opening parentheses and repeated NOT \
             operators in total"
        )));
    }
    Ok(())
}

/// Returns whether `text` ends with a `NOT` and whitespace.
fn follows_not(text: &str) -> bool {
    // The parser takes only these characters as the whitespace after an operator.
    let before = text.trim_end_matches([' ', '\t', '\r', '\n']);
    before.len() < text.len() && before.ends_with("NOT")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_at_nesting_limit_is_accepted() {
        assert!(check_nesting(&"(".repeat(500)).is_ok());
        assert!(check_nesting(&"(NOT ".repeat(500)).is_ok());
        assert!(check_nesting(&"NOT ".repeat(501)).is_ok());
    }

    #[test]
    fn query_over_nesting_limit_is_rejected() {
        let err = check_nesting(&"(".repeat(501)).unwrap_err();

        assert_eq!(
            err.to_string(),
            "Unsupported query: a query can have at most 500 opening parentheses and repeated NOT \
             operators in total"
        );
    }

    #[test]
    fn repeated_negations_with_any_whitespace_count_as_nesting() {
        for whitespace in [" ", "\t", "\r", "\n", " \t\r\n"] {
            let query = format!("NOT{whitespace}").repeat(502);

            assert!(check_nesting(&query).is_err(), "{whitespace:?}");
        }
    }

    #[test]
    fn groups_and_repeated_negations_count_together() {
        assert!(check_nesting(&"(NOT NOT ".repeat(250)).is_ok());
        assert!(check_nesting(&"(NOT NOT ".repeat(251)).is_err());
    }

    #[test]
    fn not_without_another_one_before_does_not_count_as_nesting() {
        for text in [
            "a NOT b ",
            "a^2NOT b ",
            "NOTE ",
            "BADNOT ",
            "NOTNOT a ",
            "CHECK4NOT ",
            "TOP-NOT ",
            "TOP-4NOT ",
            "\" NOT \" ",
        ] {
            assert!(check_nesting(&text.repeat(1000)).is_ok(), "{text:?}");
        }
    }
}
