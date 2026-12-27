use super::*;

#[test]
fn route_identity_json_is_identical_in_sql_and_rust() -> rusqlite::Result<()> {
    let conn = Connection::open_in_memory()?;
    let effort = RouteIdentity::Typed(RouteId::from_parts("P", "team", Some("small")));
    let literal = RouteIdentity::Typed(RouteId::from_parts("P", "team/small", None));
    let spelling = RouteIdentity::Spelling("P/team/small");
    assert_eq!(effort.route_key(), literal.route_key());
    assert_eq!(effort.boundary_key(), literal.boundary_key());
    assert_eq!(effort.boundary_key(), spelling.key());
    assert_ne!(effort.key(), literal.key());
    assert_ne!(effort.key(), spelling.key());

    for identity in [
        effort,
        literal,
        spelling,
        RouteIdentity::Typed(RouteId::from_parts(
            "p\"\\\0",
            "colon:model/β\n\u{000b}",
            Some("small/fast"),
        )),
        RouteIdentity::Spelling("p\"\\\0/β\t\u{000b}"),
    ] {
        let key = identity.key();
        let expected: String = match identity {
            RouteIdentity::Typed(id) => conn.query_row(
                "SELECT json_array(?1,?2,?3)",
                rusqlite::params![
                    id.capacity().provider(),
                    id.capacity().model(),
                    id.variant()
                ],
                |row| row.get(0),
            )?,
            RouteIdentity::Spelling(spelling) => {
                conn.query_row("SELECT json_array(?1)", [spelling], |row| row.get(0))?
            }
        };
        assert_eq!(key, expected);
        assert_eq!(RouteIdentity::decode(&key)?, identity.to_owned_identity());
    }
    Ok(())
}

#[test]
fn route_identity_validates_pair_and_json_shape() {
    assert_eq!(
        RouteIdentity::from_pair("p/a:b/c/d", "p/a:b/c"),
        RouteIdentity::Typed(RouteId::from_parts("p", "a:b/c", Some("d")))
    );
    for (route, capacity) in [
        ("p/a/", "p/a"),
        ("p/a", "p"),
        ("/a", "/a"),
        ("p//effort", "p/"),
        ("p/a/b", "p/a/bb"),
        ("p/a", "P/a"),
    ] {
        assert_eq!(
            RouteIdentity::from_pair(route, capacity),
            RouteIdentity::Spelling(route)
        );
    }
    for invalid in [
        "[null]",
        "[]",
        "[1]",
        "{}",
        "[\"p\",\"m\"]",
        "[\"p\",\"\",null]",
    ] {
        assert!(RouteIdentity::decode(invalid).is_err(), "{invalid}");
    }
}
