//! The files of a node that say which format they are in.
//!
//! In an update the binary of one version finds what another one wrote. It
//! has to say so, and not take a whole file for a damaged one: somebody would
//! repair it. So the format is looked at first and on its own. Everything else
//! can be different in another one.

use serde::Deserialize;
use serde::de::DeserializeOwned;

/// Reads a JSON file with its format in a field of that name. The error says
/// what is wrong with it.
pub(crate) fn from_json<T: DeserializeOwned>(bytes: &[u8], known: u32) -> Result<T, String> {
    #[derive(Deserialize)]
    struct Numbered {
        format: u32,
    }
    let is_known = |file: Numbered| match file.format {
        format if format == known => Ok(()),
        other => Err(another(other, known)),
    };
    let file = serde_json::from_slice(bytes).map_err(|error| error.to_string());
    file.and_then(is_known)?;
    serde_json::from_slice(bytes).map_err(|error| error.to_string())
}

/// What is said of a file in a format that this binary does not know.
pub(crate) fn another(found: u32, known: u32) -> String {
    format!("it is in format {found}, and this binary only reads {known}")
}

/// Checks that `text` is a file of type `T` as it is written today. The files
/// of version 1 are read by every later one, and the nodes beside it read
/// what this one writes. So what fails here needs a new format, or goes back.
#[cfg(test)]
pub(crate) fn assert_fixed<T: DeserializeOwned + serde::Serialize>(known: u32, text: &str) {
    let file: T = from_json(text.as_bytes(), known).expect("readable");
    assert_eq!(serde_json::to_string_pretty(&file).expect("text"), text);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, Deserialize, PartialEq)]
    struct File {
        format: u32,
        name: String,
    }

    #[test]
    fn the_format_is_named_whatever_else_is_in_the_file() {
        let read = |text: &str| from_json::<File>(text.as_bytes(), 3);
        let name = "a".to_owned();
        assert_eq!(
            read(r#"{"format": 3, "name": "a"}"#),
            Ok(File { format: 3, name })
        );
        for other in [
            r#"{"format": 4, "name": "a"}"#,
            r#"{"format": 4}"#,
            r#"{"name": ["a", 1], "format": 4, "more": {}}"#,
        ] {
            assert_eq!(read(other), Err(another(4, 3)), "{other}");
        }
        for (damaged, why) in [
            (r#"{"format": 3}"#, "missing field `name`"),
            (r#"{"name": "a"}"#, "missing field `format`"),
            (r#"{"format": 3, "name""#, "EOF"),
        ] {
            let error = read(damaged).expect_err(damaged);
            assert!(error.contains(why), "{damaged}: {error}");
        }
    }
}
