//! S3 XML 响应解析（roxmltree，只读 DOM；响应体读取上限见 `client::MAX_XML_BODY`）。

use roxmltree::{Document, Node};

/// S3 错误响应 `<Error><Code>…</Code><Message>…</Message></Error>`。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct S3ErrorBody {
    pub code: String,
    pub message: String,
}

/// ListObjectsV2 的一项。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ListedObject {
    pub key: String,
    pub last_modified: String,
    pub e_tag: Option<String>,
    pub size: u64,
}

/// ListObjectsV2 的一页。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ListPage {
    pub objects: Vec<ListedObject>,
    pub common_prefixes: Vec<String>,
    pub next_token: Option<String>,
}

fn child<'a>(node: Node<'a, 'a>, name: &str) -> Option<Node<'a, 'a>> {
    node.children()
        .find(|c| c.is_element() && c.tag_name().name() == name)
}

fn child_text(node: Node<'_, '_>, name: &str) -> Option<String> {
    child(node, name).map(|c| c.text().unwrap_or_default().to_owned())
}

fn parse(text: &str) -> Result<Document<'_>, String> {
    Document::parse(text).map_err(|e| format!("malformed S3 XML response: {e}"))
}

/// 解析错误响应体；不是 `<Error>` 文档时返回 `None`。
pub(crate) fn parse_error(text: &str) -> Option<S3ErrorBody> {
    let doc = Document::parse(text).ok()?;
    let root = doc.root_element();
    (root.tag_name().name() == "Error").then(|| S3ErrorBody {
        code: child_text(root, "Code").unwrap_or_default(),
        message: child_text(root, "Message").unwrap_or_default(),
    })
}

/// 解析 `ListBucketResult`（ListObjectsV2）。
/// 文档根元素名是否为 `name`。
pub(crate) fn is_root(text: &str, name: &str) -> bool {
    roxmltree::Document::parse(text).is_ok_and(|doc| doc.root_element().tag_name().name() == name)
}

pub(crate) fn parse_list(text: &str) -> Result<ListPage, String> {
    let doc = parse(text)?;
    let root = doc.root_element();
    if root.tag_name().name() != "ListBucketResult" {
        return Err(format!(
            "unexpected S3 list response root <{}>",
            root.tag_name().name()
        ));
    }
    let mut page = ListPage::default();
    for node in root.children().filter(|c| c.is_element()) {
        match node.tag_name().name() {
            "Contents" => {
                let key = child_text(node, "Key").ok_or("list entry without Key")?;
                let size = child_text(node, "Size")
                    .ok_or("list entry without Size")?
                    .trim()
                    .parse()
                    .map_err(|e| format!("invalid list entry Size: {e}"))?;
                page.objects.push(ListedObject {
                    key,
                    last_modified: child_text(node, "LastModified").unwrap_or_default(),
                    e_tag: child_text(node, "ETag"),
                    size,
                });
            }
            "CommonPrefixes" => {
                if let Some(prefix) = child_text(node, "Prefix") {
                    page.common_prefixes.push(prefix);
                }
            }
            _ => {}
        }
    }
    let truncated = child_text(root, "IsTruncated").is_some_and(|t| t.trim() == "true");
    if truncated {
        let token = child_text(root, "NextContinuationToken")
            .filter(|t| !t.is_empty())
            .ok_or("truncated S3 list response without NextContinuationToken")?;
        page.next_token = Some(token);
    }
    Ok(page)
}

/// 转义 XML 文本（测试替身生成列举响应用）。
#[cfg(test)]
pub(crate) fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_list_page_with_prefixes_and_token() {
        let page = parse_list(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>b</Name><Prefix>p/</Prefix><KeyCount>2</KeyCount><IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok&amp;1</NextContinuationToken>
  <Contents><Key>p/a&lt;1&gt;</Key><LastModified>2026-12-01T00:00:00.000Z</LastModified>
    <ETag>&quot;abc&quot;</ETag><Size>5</Size></Contents>
  <CommonPrefixes><Prefix>p/d/</Prefix></CommonPrefixes>
</ListBucketResult>"#,
        )
        .unwrap();
        assert_eq!(page.objects.len(), 1);
        assert_eq!(page.objects[0].key, "p/a<1>");
        assert_eq!(page.objects[0].e_tag.as_deref(), Some("\"abc\""));
        assert_eq!(page.objects[0].size, 5);
        assert_eq!(page.common_prefixes, vec!["p/d/".to_owned()]);
        assert_eq!(page.next_token.as_deref(), Some("tok&1"));
    }

    #[test]
    fn truncated_without_token_is_an_error() {
        let err =
            parse_list("<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>")
                .unwrap_err();
        assert!(err.contains("NextContinuationToken"), "{err}");
    }

    #[test]
    fn parses_error_bodies_and_escapes() {
        let body = "<Error><Code>SlowDown</Code><Message>Please reduce</Message></Error>";
        assert_eq!(
            parse_error(body),
            Some(S3ErrorBody {
                code: "SlowDown".into(),
                message: "Please reduce".into()
            })
        );
        assert_eq!(parse_error("<ListBucketResult/>"), None);
        assert_eq!(parse_error("not xml"), None);
        assert_eq!(escape("a<&>\"'"), "a&lt;&amp;&gt;&quot;&apos;");
    }
}
