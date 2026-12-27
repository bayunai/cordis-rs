//! 从已验证版本的原文定位值起点，不搜索字段文本，不读盘。
use crate::codec::Format;
use cordis_loader::{PositionResolver, SourcePosition};
use serde_json::value::RawValue;
use yaml_rust2::parser::{Event, Parser};

impl Format {
    pub(crate) fn resolver(self) -> PositionResolver {
        match self {
            Self::Toml => toml_position,
            Self::Json => json_position,
            Self::Yaml => yaml_position,
        }
    }
}

fn segments(pointer: &str) -> impl Iterator<Item = String> + '_ {
    pointer
        .split('/')
        .skip(1)
        .map(|key| key.replace("~1", "/").replace("~0", "~"))
}

fn position(text: &str, offset: usize) -> Option<SourcePosition> {
    let before = text.get(..offset)?;
    let mut lines = before.split('\n');
    let column = lines.next_back()?.chars().count() + 1;
    Some(SourcePosition {
        line: lines.count() + 1,
        column,
    })
}

/// 从已读取的 TOML 原文定位 JSON Pointer 对应的值。
pub fn toml_position(bytes: &[u8], pointer: &str) -> Option<SourcePosition> {
    let text = std::str::from_utf8(bytes).ok()?;
    let doc = toml_edit::ImDocument::parse(text).ok()?;
    let mut item = doc.as_item();
    for key in segments(pointer) {
        item = if item.is_array() || item.is_array_of_tables() {
            item.get(key.parse::<usize>().ok()?)?
        } else {
            item.get(key.as_str())?
        };
    }
    position(text, item.span()?.start)
}

fn json_position(bytes: &[u8], pointer: &str) -> Option<SourcePosition> {
    let text = std::str::from_utf8(bytes).ok()?;
    // RawValue 借用原始切片，即使多个字段的值完全相同也能区分。
    let mut value: &RawValue = serde_json::from_str(text).ok()?;
    for key in segments(pointer) {
        value = match value.get().as_bytes().first()? {
            b'[' => *serde_json::from_str::<Vec<&RawValue>>(value.get())
                .ok()?
                .get(key.parse::<usize>().ok()?)?,
            b'{' => {
                *serde_json::from_str::<std::collections::HashMap<String, &RawValue>>(value.get())
                    .ok()?
                    .get(&key)?
            }
            _ => return None,
        };
    }
    position(
        text,
        (value.get().as_ptr() as usize).checked_sub(text.as_ptr() as usize)?,
    )
}

fn yaml_position(bytes: &[u8], pointer: &str) -> Option<SourcePosition> {
    let mut parser = Parser::new_from_str(std::str::from_utf8(bytes).ok()?);
    let mut node = parser.next_token().ok()?;
    while matches!(node.0, Event::StreamStart | Event::DocumentStart) {
        node = parser.next_token().ok()?;
    }
    for key in segments(pointer) {
        let sequence = match node.0 {
            Event::MappingStart(..) => false,
            Event::SequenceStart(..) => true,
            _ => return None,
        };
        let mut index = 0usize;
        loop {
            let matched = if sequence {
                index == key.parse::<usize>().ok()?
            } else {
                let Event::Scalar(name, ..) = parser.next_token().ok()?.0 else {
                    return None;
                };
                name == key
            };
            node = parser.next_token().ok()?;
            if matches!(
                node.0,
                Event::SequenceEnd | Event::MappingEnd | Event::StreamEnd
            ) {
                return None;
            }
            if matched {
                break;
            }
            // 按事件深度跳过整个兄弟节点，包含流式及缩进式集合。
            let mut depth = 0usize;
            loop {
                match node.0 {
                    Event::SequenceStart(..) | Event::MappingStart(..) => depth += 1,
                    Event::SequenceEnd | Event::MappingEnd => depth = depth.checked_sub(1)?,
                    Event::StreamEnd | Event::DocumentEnd => return None,
                    _ => {}
                }
                if depth == 0 {
                    break;
                }
                node = parser.next_token().ok()?;
            }
            index += 1;
        }
    }
    Some(SourcePosition {
        line: node.1.line(),
        column: node.1.col() + 1,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_value_positions_in_arrays_and_escaped_keys() {
        for (format, text) in [
            (
                Format::Toml,
                "[[items]]\r\nvalues = [1, 1]\r\n[[items]]\r\n'中/~' = [1, 1]",
            ),
            (
                Format::Json,
                "{\"items\":[{\"values\":[1,1]},\n{\"中/~\":[1, 1]}]}",
            ),
            (
                Format::Yaml,
                "items:\n  - values: [1, 1]\n  - '中/~': [1, 1]\n",
            ),
        ] {
            let locate = format.resolver();
            assert_eq!(
                locate(text.as_bytes(), "/items/1/中~1~0/1"),
                position(text, text.rfind('1').unwrap())
            );
            assert_eq!(locate(text.as_bytes(), "/items/2"), None);
        }
    }
}
