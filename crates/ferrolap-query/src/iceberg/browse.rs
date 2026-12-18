//! M9-4B：外部目录浏览（列举命名空间下的表、读取表的当前 schema）。
//!
//! - `iceberg_rest`：调用已有 `list_namespaces` / `list_tables`。
//! - `iceberg_filesystem`：本地 warehouse 列出 `<warehouse>/<namespace>/` 下含
//!   `metadata/` 目录的子目录；S3 warehouse 用 `IcebergObjectReader::list_prefix`。
//!   列举始终限制在 warehouse 沙箱内。
//! - 只提供 `credential`、未提供 `token` 的 REST 目录在任何访问前明确报错，
//!   不发出匿名请求。

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use ferrolap_catalog::{CatalogStore, ExternalCatalogKind, ExternalCatalogMeta};
use ferrolap_common::{Error, ErrorKind, Result};

use super::sandbox::WarehouseSandbox;
use super::store::{IcebergObjectReader, ResolvedLocation, wants_s3_backend};
use super::{S3Location, load_external_table, rest};

/// 只提供 `credential` 的 REST 目录的错误文本。
pub const CREDENTIAL_ONLY_MESSAGE: &str = "iceberg_rest external catalog with only 'credential' is unsupported: OAuth2 client credentials flow is not supported yet; provide 'token' instead";

/// REST 目录只提供 `credential`、未提供 `token`。
pub fn is_credential_only_rest(meta: &ExternalCatalogMeta) -> bool {
    meta.kind == ExternalCatalogKind::IcebergRest
        && meta.properties.contains_key("credential")
        && !meta.properties.contains_key("token")
}

/// 访问 REST 目录前的认证检查：只含 `credential` 时返回 `Unsupported`。
pub fn check_rest_auth(meta: &ExternalCatalogMeta) -> Result<()> {
    if is_credential_only_rest(meta) {
        return Err(Error::unsupported(CREDENTIAL_ONLY_MESSAGE));
    }
    Ok(())
}

async fn catalog_meta(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
) -> Result<ExternalCatalogMeta> {
    catalog
        .get_external_catalog(catalog_name)
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::DatabaseNotFound,
                format!("external catalog '{catalog_name}' not found"),
            )
        })
}

fn namespace_not_found(catalog_name: &str, namespace: &str) -> Error {
    Error::new(
        ErrorKind::DatabaseNotFound,
        format!("external namespace '{catalog_name}.{namespace}' not found"),
    )
}

fn rest_client_for(
    catalog_name: &str,
    meta: &ExternalCatalogMeta,
) -> Result<Arc<rest::IcebergRestClient>> {
    check_rest_auth(meta)?;
    let uri = meta.properties.get("uri").ok_or_else(|| {
        Error::invalid_argument(format!("external catalog '{catalog_name}' is missing uri"))
    })?;
    let token = meta.properties.get("token").map(String::as_str);
    super::rest_client(catalog_name, uri, token)
}

fn warehouse_reader(
    catalog_name: &str,
    meta: &ExternalCatalogMeta,
) -> Result<(String, IcebergObjectReader)> {
    let warehouse = meta
        .properties
        .get("warehouse")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            Error::invalid_argument(format!(
                "external catalog '{catalog_name}' is missing warehouse"
            ))
        })?
        .to_owned();
    let reader = if wants_s3_backend(&meta.properties) {
        IcebergObjectReader::s3_from_properties(&meta.properties)?
    } else {
        IcebergObjectReader::local(&warehouse)?
    };
    Ok((warehouse, reader))
}

/// 列出外部目录 `<catalog_name>.<namespace>` 下的表名（已排序）。
pub async fn list_external_tables(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
    namespace: &str,
) -> Result<Vec<String>> {
    let meta = catalog_meta(catalog, catalog_name).await?;
    check_rest_auth(&meta)?;
    WarehouseSandbox::check_segment("namespace", namespace)?;
    let mut tables = match meta.kind {
        ExternalCatalogKind::IcebergRest => {
            list_rest_tables(catalog_name, namespace, &meta).await?
        }
        ExternalCatalogKind::IcebergFilesystem => {
            list_filesystem_tables(catalog_name, namespace, &meta).await?
        }
    };
    tables.sort();
    tables.dedup();
    Ok(tables)
}

async fn list_rest_tables(
    catalog_name: &str,
    namespace: &str,
    meta: &ExternalCatalogMeta,
) -> Result<Vec<String>> {
    let client = rest_client_for(catalog_name, meta)?;
    let namespaces = client.list_namespaces().await?;
    let found = namespaces
        .iter()
        .any(|parts| parts.len() == 1 && parts[0] == namespace);
    if !found {
        if namespaces
            .iter()
            .any(|parts| parts.len() > 1 && parts.first().map(String::as_str) == Some(namespace))
        {
            return Err(Error::unsupported(format!(
                "multi-level Iceberg namespace under '{catalog_name}.{namespace}' is unsupported in SHOW TABLES"
            )));
        }
        return Err(namespace_not_found(catalog_name, namespace));
    }
    client.list_tables(&[namespace.to_owned()]).await
}

/// 列出 REST 目录的单级命名空间；返回 `(单级命名空间, 是否存在多级命名空间)`。
pub async fn list_rest_namespaces(
    catalog_name: &str,
    meta: &ExternalCatalogMeta,
) -> Result<(Vec<String>, bool)> {
    let client = rest_client_for(catalog_name, meta)?;
    let namespaces = client.list_namespaces().await?;
    let multi = namespaces.iter().any(|parts| parts.len() > 1);
    let mut single = namespaces
        .into_iter()
        .filter(|parts| parts.len() == 1)
        .map(|mut parts| parts.remove(0))
        .collect::<Vec<_>>();
    single.sort();
    Ok((single, multi))
}

async fn list_filesystem_tables(
    catalog_name: &str,
    namespace: &str,
    meta: &ExternalCatalogMeta,
) -> Result<Vec<String>> {
    let (_, reader) = warehouse_reader(catalog_name, meta)?;
    match &reader {
        IcebergObjectReader::Local { sandbox } => {
            list_local_tables(sandbox, catalog_name, namespace)
        }
        IcebergObjectReader::S3 { .. } => list_s3_tables(&reader, catalog_name, namespace).await,
    }
}

fn list_local_tables(
    sandbox: &WarehouseSandbox,
    catalog_name: &str,
    namespace: &str,
) -> Result<Vec<String>> {
    let candidate = sandbox.root().join(namespace);
    let resolved = match std::fs::canonicalize(&candidate) {
        Ok(path) => path,
        Err(_) => return Err(namespace_not_found(catalog_name, namespace)),
    };
    if !resolved.starts_with(sandbox.root()) {
        return Err(Error::invalid_argument(format!(
            "Iceberg namespace path '{}' resolves to '{}' outside the warehouse '{}'",
            candidate.display(),
            resolved.display(),
            sandbox.root().display()
        )));
    }
    if !resolved.is_dir() {
        return Err(namespace_not_found(catalog_name, namespace));
    }
    let mut tables = Vec::new();
    for entry in std::fs::read_dir(&resolved).map_err(|error| {
        Error::invalid_argument(format!(
            "cannot list Iceberg namespace {}: {error}",
            resolved.display()
        ))
    })? {
        let entry = entry.map_err(|error| {
            Error::invalid_argument(format!("cannot list Iceberg namespace: {error}"))
        })?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if WarehouseSandbox::check_segment("table", &name).is_err() {
            continue;
        }
        // 跟随符号链接后仍须位于 warehouse 内，否则不视为表。
        let Ok(child) = std::fs::canonicalize(entry.path()) else {
            continue;
        };
        if !child.starts_with(sandbox.root()) || !child.is_dir() {
            continue;
        }
        let Ok(metadata_dir) = std::fs::canonicalize(child.join("metadata")) else {
            continue;
        };
        if metadata_dir.starts_with(sandbox.root()) && metadata_dir.is_dir() {
            tables.push(name);
        }
    }
    Ok(tables)
}

/// 取列举结果中的最后一段名字（S3 返回完整 key 或前缀）。
fn last_segment(name: &str) -> String {
    name.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(name)
        .to_owned()
}

fn s3_child(base: &S3Location, segment: &str) -> S3Location {
    let mut key_segments = base.key_segments.clone();
    key_segments.push(segment.to_owned());
    S3Location {
        bucket: base.bucket.clone(),
        key_segments,
    }
}

async fn list_s3_tables(
    reader: &IcebergObjectReader,
    catalog_name: &str,
    namespace: &str,
) -> Result<Vec<String>> {
    let sandbox = reader
        .s3_sandbox()
        .ok_or_else(|| Error::internal("S3 reader without S3 sandbox"))?;
    // `table_root(namespace, "metadata")` 的父级即 `<warehouse>/<namespace>`。
    let probe = sandbox.table_root(namespace, "metadata")?;
    let mut segments = probe.key_segments.clone();
    segments.pop();
    let namespace_loc = S3Location {
        bucket: probe.bucket.clone(),
        key_segments: segments,
    };
    let children = reader
        .list_prefix(&ResolvedLocation::S3(namespace_loc.clone()))
        .await?;
    if children.is_empty() {
        return Err(namespace_not_found(catalog_name, namespace));
    }
    let mut tables = Vec::new();
    for child in children {
        let name = last_segment(&child);
        if WarehouseSandbox::check_segment("table", &name).is_err() {
            continue;
        }
        let table_loc = s3_child(&namespace_loc, &name);
        let grandchildren = reader
            .list_prefix(&ResolvedLocation::S3(table_loc))
            .await
            .unwrap_or_default();
        if grandchildren
            .iter()
            .any(|entry| last_segment(entry) == "metadata")
        {
            tables.push(name);
        }
    }
    Ok(tables)
}

/// filesystem 目录下的命名空间：warehouse 根下至少含一个表目录的子目录。
///
/// 返回 `(命名空间, 是否存在无法作为单段命名空间列出的目录)`。
pub async fn list_filesystem_namespaces(
    catalog_name: &str,
    meta: &ExternalCatalogMeta,
) -> Result<Vec<String>> {
    let (_, reader) = warehouse_reader(catalog_name, meta)?;
    let mut namespaces = Vec::new();
    match &reader {
        IcebergObjectReader::Local { sandbox } => {
            for entry in std::fs::read_dir(sandbox.root()).map_err(|error| {
                Error::invalid_argument(format!(
                    "cannot list Iceberg warehouse {}: {error}",
                    sandbox.root().display()
                ))
            })? {
                let Ok(entry) = entry else { continue };
                let name = entry.file_name().to_string_lossy().into_owned();
                if WarehouseSandbox::check_segment("namespace", &name).is_err() {
                    continue;
                }
                if !list_local_tables(sandbox, catalog_name, &name)
                    .unwrap_or_default()
                    .is_empty()
                {
                    namespaces.push(name);
                }
            }
        }
        IcebergObjectReader::S3 { sandbox, .. } => {
            let root = sandbox.warehouse_uri();
            let root_loc = super::s3_sandbox::parse_s3_location(&root, "warehouse")?;
            let children = reader.list_prefix(&ResolvedLocation::S3(root_loc)).await?;
            for child in children {
                let name = last_segment(&child);
                if WarehouseSandbox::check_segment("namespace", &name).is_err() {
                    continue;
                }
                if !list_s3_tables(&reader, catalog_name, &name)
                    .await
                    .unwrap_or_default()
                    .is_empty()
                {
                    namespaces.push(name);
                }
            }
        }
    }
    namespaces.sort();
    namespaces.dedup();
    Ok(namespaces)
}

/// 列出外部目录的单级命名空间（已排序），供 `SHOW {DATABASES | SCHEMAS} FROM <catalog>`
/// 与 `information_schema.schemata` 使用（M9-5C）。
///
/// 目录名不是外部目录时返回 `DatabaseNotFound`。只提供 `credential` 的 REST 目录在
/// 发出任何请求之前返回 `Unsupported`。REST 目录含多级命名空间时返回 `Unsupported`，
/// 不静默只列单级。filesystem 列举限制在 warehouse 沙箱内，只列至少含一个表目录的子目录。
pub async fn list_external_namespaces(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
) -> Result<Vec<String>> {
    let meta = catalog_meta(catalog, catalog_name).await?;
    check_rest_auth(&meta)?;
    match meta.kind {
        ExternalCatalogKind::IcebergRest => {
            let (single, multi) = list_rest_namespaces(catalog_name, &meta).await?;
            if multi {
                return Err(Error::unsupported(format!(
                    "external catalog '{catalog_name}' has multi-level namespaces, which are unsupported"
                )));
            }
            Ok(single)
        }
        ExternalCatalogKind::IcebergFilesystem => {
            list_filesystem_namespaces(catalog_name, &meta).await
        }
    }
}

/// 外部目录的全部 `(命名空间, 表)`，供 `information_schema` 使用。
///
/// 多级命名空间无法表示为 `<catalog>.<namespace>`，返回 `Unsupported`，
/// 调用方据此产生警告而不是静默漏列。
pub async fn list_external_catalog_tables(
    catalog_name: &str,
    meta: &ExternalCatalogMeta,
) -> Result<Vec<(String, String)>> {
    check_rest_auth(meta)?;
    let namespaces = match meta.kind {
        ExternalCatalogKind::IcebergRest => {
            let (single, multi) = list_rest_namespaces(catalog_name, meta).await?;
            if multi {
                return Err(Error::unsupported(format!(
                    "external catalog '{catalog_name}' has multi-level namespaces, which are unsupported in information_schema"
                )));
            }
            single
        }
        ExternalCatalogKind::IcebergFilesystem => {
            list_filesystem_namespaces(catalog_name, meta).await?
        }
    };
    let mut out = Vec::new();
    for namespace in namespaces {
        let tables = match meta.kind {
            ExternalCatalogKind::IcebergRest => {
                let client = rest_client_for(catalog_name, meta)?;
                let mut tables = client.list_tables(std::slice::from_ref(&namespace)).await?;
                tables.sort();
                tables
            }
            ExternalCatalogKind::IcebergFilesystem => {
                list_filesystem_tables(catalog_name, &namespace, meta).await?
            }
        };
        for table in tables {
            out.push((namespace.clone(), table));
        }
    }
    Ok(out)
}

/// 外部表当前 schema（与不带版本子句的 `SELECT *` 输出 schema 一致）。
pub async fn external_table_schema(
    catalog: &dyn CatalogStore,
    catalog_name: &str,
    namespace: &str,
    table: &str,
) -> Result<SchemaRef> {
    let provider = load_external_table(catalog, catalog_name, namespace, table).await?;
    Ok(provider.schema())
}
