/*
 * Copyright 2026-present ScyllaDB
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

use regex_syntax::Parser;
use regex_syntax::hir::Class;
use regex_syntax::hir::Hir;
use regex_syntax::hir::HirKind;
use regex_syntax::utf8::Utf8Sequences;
use tantivy::query::QueryParserError;
use tantivy::query_grammar::UserInputAst;
use tantivy::query_grammar::UserInputLeaf;

/// Sets `field` on every regex in `ast` that has no field. tantivy runs a regex only on the field
/// that the regex names, so without it the regex is rejected.
pub(super) fn set_regex_field(ast: &mut UserInputAst, field: &str) {
    match ast {
        UserInputAst::Clause(clauses) => {
            for (_, clause) in clauses {
                set_regex_field(clause, field);
            }
        }
        UserInputAst::Boost(boosted, _) => set_regex_field(boosted, field),
        UserInputAst::Leaf(leaf) => {
            if let UserInputLeaf::Regex {
                field: regex_field, ..
            } = leaf.as_mut()
                && regex_field.is_none()
            {
                *regex_field = Some(field.to_string());
            }
        }
    }
}

/// Returns an error when a regex of `ast` cannot be parsed, or when the regexes of `ast` are too
/// costly to compile:
/// - the query has too many regexes,
/// - a regex has more bytes than the default of OpenSearch's
///   [`index.max_regex_length`](https://docs.opensearch.org/latest/query-dsl/term/regexp/),
/// - the automata that tantivy would build for all regexes of the query are too large.
pub(super) fn check_regexes(ast: &UserInputAst) -> Result<(), QueryParserError> {
    // Both budgets follow how tantivy compiles a regex and bound the time it takes.
    // Fits two `\w` with a few literal bytes, as in `\w*fox\w*`.
    const REGEX_AUTOMATON_SIZE_LIMIT: usize = 10_760;
    // `(a?){5380}` is within the automaton size limit but takes about 2 s: many repeated
    // characters are slow.
    const REGEX_EXPANDED_CHARACTER_LIMIT: usize = 64;
    // The whole regex is parsed before its size can be checked.
    const REGEX_BYTE_LENGTH_LIMIT: usize = 1000;
    // tantivy compiles every regex of a query, so their costs add up.
    const REGEX_COUNT_LIMIT: usize = 3;
    let mut regexes = 0;
    let mut automaton_size: usize = 0;
    let mut expanded_characters: usize = 0;
    let mut asts = vec![ast];
    while let Some(ast) = asts.pop() {
        match ast {
            UserInputAst::Clause(clauses) => asts.extend(clauses.iter().map(|(_, clause)| clause)),
            UserInputAst::Boost(boosted, _) => asts.push(boosted),
            UserInputAst::Leaf(leaf) => {
                let UserInputLeaf::Regex { pattern, .. } = leaf.as_ref() else {
                    continue;
                };
                regexes += 1;
                if regexes > REGEX_COUNT_LIMIT {
                    return Err(QueryParserError::UnsupportedQuery(format!(
                        "a query can have at most {REGEX_COUNT_LIMIT} regexes"
                    )));
                }
                if pattern.len() > REGEX_BYTE_LENGTH_LIMIT {
                    return Err(QueryParserError::UnsupportedQuery(format!(
                        "a regex can be at most {REGEX_BYTE_LENGTH_LIMIT} bytes long"
                    )));
                }
                let regex = Parser::new().parse(pattern).map_err(|err| {
                    QueryParserError::UnsupportedQuery(format!("Invalid regex: {err}"))
                })?;
                automaton_size = automaton_size.saturating_add(regex_automaton_size(&regex));
                expanded_characters =
                    expanded_characters.saturating_add(expanded_character_count(&regex));
                if automaton_size > REGEX_AUTOMATON_SIZE_LIMIT
                    || expanded_characters > REGEX_EXPANDED_CHARACTER_LIMIT
                {
                    return Err(QueryParserError::UnsupportedQuery(
                        "the regexes of a query are too complex".to_string(),
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Returns the number of instructions in the automaton that tantivy compiles `regex` to, without
/// the final match instruction.
fn regex_automaton_size(regex: &Hir) -> usize {
    match regex.kind() {
        HirKind::Empty | HirKind::Look(_) | HirKind::Class(Class::Bytes(_)) => 0,
        HirKind::Literal(literal) => literal.0.len(),
        // Every UTF-8 byte sequence of the class is an alternative.
        HirKind::Class(Class::Unicode(class)) => class
            .ranges()
            .iter()
            .flat_map(|range| Utf8Sequences::new(range.start(), range.end()))
            .map(|sequence| sequence.len() + 2)
            .fold(0, usize::saturating_add)
            .saturating_sub(2),
        HirKind::Capture(group) => regex_automaton_size(&group.sub),
        HirKind::Concat(parts) => parts
            .iter()
            .map(regex_automaton_size)
            .fold(0, usize::saturating_add),
        // Every alternative but the last adds a branch and a jump.
        HirKind::Alternation(alternatives) => alternatives
            .iter()
            .map(|alternative| regex_automaton_size(alternative).saturating_add(2))
            .fold(0, usize::saturating_add)
            .saturating_sub(2),
        HirKind::Repetition(repetition) => {
            let repeated = regex_automaton_size(&repetition.sub);
            let min = repetition.min as usize;
            match repetition.max {
                // Every optional copy adds a branch.
                Some(max) => min.saturating_mul(repeated).saturating_add(
                    (max as usize)
                        .saturating_sub(min)
                        .saturating_mul(repeated.saturating_add(1)),
                ),
                // One more copy loops back with a branch and a jump.
                None => min
                    .saturating_add(1)
                    .saturating_mul(repeated)
                    .saturating_add(2),
            }
        }
    }
}

/// Returns the number of literal bytes and character classes in `regex`, counting a repeated part
/// once for every copy that tantivy compiles.
fn expanded_character_count(regex: &Hir) -> usize {
    match regex.kind() {
        HirKind::Empty | HirKind::Look(_) => 0,
        HirKind::Literal(literal) => literal.0.len(),
        HirKind::Class(_) => 1,
        HirKind::Capture(group) => expanded_character_count(&group.sub),
        HirKind::Concat(parts) | HirKind::Alternation(parts) => parts
            .iter()
            .map(expanded_character_count)
            .fold(0, usize::saturating_add),
        HirKind::Repetition(repetition) => {
            let copies = repetition.max.unwrap_or(repetition.min.saturating_add(1));
            expanded_character_count(&repetition.sub).saturating_mul(copies as usize)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::query_grammar;

    #[test]
    fn regex_over_expanded_character_limit_is_rejected() {
        let ast = query_grammar::parse_query("/(a?){2000}/").unwrap();

        let err = check_regexes(&ast).unwrap_err();

        // 2,000 copies of `a?` are over the expanded character limit, though under the automaton
        // size limit.
        assert_eq!(
            err.to_string(),
            "Unsupported query: the regexes of a query are too complex"
        );
    }

    #[test]
    fn regex_over_byte_length_limit_is_rejected() {
        // 1,000 characters, but 1,001 bytes, because `ó` takes two bytes.
        let query = format!("/fó{}xy/", "(?:)".repeat(249));
        let ast = query_grammar::parse_query(&query).unwrap();

        let err = check_regexes(&ast).unwrap_err();

        // The regex is over the length limit in bytes.
        assert_eq!(
            err.to_string(),
            "Unsupported query: a regex can be at most 1000 bytes long"
        );
    }

    #[test]
    fn query_over_regex_count_limit_is_rejected() {
        let ast = query_grammar::parse_query("/a/ /b/ /c/ /d/").unwrap();

        let err = check_regexes(&ast).unwrap_err();

        // Four distinct regexes are one more than the limit.
        assert_eq!(
            err.to_string(),
            "Unsupported query: a query can have at most 3 regexes"
        );
    }

    #[test]
    fn regex_with_many_repeated_classes_is_rejected() {
        // tantivy compiles every `+` as two copies, so this has 80 copies of `[a-z]?`.
        let ast = query_grammar::parse_query("/((([a-z]?){20})+)+/").unwrap();

        let err = check_regexes(&ast).unwrap_err();

        // The copies of nested `+` multiply, so the regex is over the expanded character limit.
        assert_eq!(
            err.to_string(),
            "Unsupported query: the regexes of a query are too complex"
        );
    }

    #[test]
    fn automaton_size_limit_applies_to_all_regexes_of_a_query() {
        // Each regex has an automaton of 10,759 instructions and 5 expanded characters, so either
        // one alone is accepted.
        let ast = query_grammar::parse_query(r"/\w*fox\w*/ /\w*dog\w*/").unwrap();

        let err = check_regexes(&ast).unwrap_err();

        // Together the regexes are over the automaton size limit, though under the expanded
        // character limit.
        assert_eq!(
            err.to_string(),
            "Unsupported query: the regexes of a query are too complex"
        );
    }

    #[test]
    fn regex_over_nest_limit_is_rejected() {
        // 251 nested groups are one more than the default nest limit of 250 in regex_syntax.
        let query = format!("/{}a{}/", "(".repeat(251), ")".repeat(251));
        let ast = query_grammar::parse_query(&query).unwrap();

        let err = check_regexes(&ast).unwrap_err();

        // The regex is rejected before its size is computed by recursion over its nesting.
        assert!(
            err.to_string()
                .ends_with("exceed the maximum number of nested parentheses/brackets (250)"),
            "{err}"
        );
    }

    #[test]
    fn invalid_regex_is_rejected() {
        let ast = query_grammar::parse_query("/fo(/").unwrap();

        let err = check_regexes(&ast).unwrap_err();

        // The regex has an unclosed group, so it is rejected as invalid.
        assert!(
            err.to_string()
                .starts_with("Unsupported query: Invalid regex: "),
            "{err}"
        );
    }
}
