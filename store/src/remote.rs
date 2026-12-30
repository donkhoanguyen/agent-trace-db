//! Where a store lives: a local folder or a prefix in an S3 bucket.
//!
//! S3 settings come from the usual variables: `AWS_ACCESS_KEY_ID`,
//! `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` and, for another service, `AWS_ENDPOINT_URL`.
//! A store on S3 is read-only. Readers fetch byte ranges, never whole data files.
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use datafusion::prelude::SessionContext;
use futures::{StreamExt, stream::BoxStream};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as Key;
use object_store::{
    CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::collections::HashMap;
use std::fmt;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use url::Url;

use crate::storage::pieces::PieceFile;

#[derive(Debug, Clone)]
pub enum Place {
    Local(PathBuf),
    Remote {
        bucket: Url,
        prefix: Key,
        client: Arc<dyn ObjectStore>,
    },
}

impl Place {
    pub fn open(text: &str) -> Result<Self> {
        if !text.starts_with("s3://") {
            return Ok(Self::Local(text.into()));
        }
        let url = Url::parse(text).with_context(|| text.to_owned())?;
        let name = url.host_str().context("The address needs a bucket")?;
        let mut settings = AmazonS3Builder::from_env().with_bucket_name(name);
        // The user typed the endpoint, so a plain http:// address is a choice.
        let endpoint = ["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", "AWS_ENDPOINT"]
            .iter()
            .find_map(|name| std::env::var(name).ok());
        if let Some(address) = endpoint {
            settings = settings
                .with_allow_http(address.starts_with("http://"))
                .with_endpoint(address);
        }
        let client = Arc::new(settings.build()?);
        Self::remote(&url, client)
    }

    /// Use any object store. Tests pass one that stays in memory.
    pub fn remote(url: &Url, client: Arc<dyn ObjectStore>) -> Result<Self> {
        let prefix = Key::from_url_path(url.path())?;
        let mut bucket = url.clone();
        bucket.set_path("/");
        Ok(Self::Remote {
            bucket,
            prefix,
            client: Arc::new(Fixed {
                inner: client,
                known: Mutex::default(),
            }),
        })
    }

    /// Let DataFusion read this place's files.
    pub fn register(&self, ctx: &SessionContext) {
        if let Self::Remote { bucket, client, .. } = self {
            ctx.register_object_store(bucket, client.clone());
        }
    }

    /// The name that DataFusion uses for one file.
    pub fn url(&self, name: &str) -> Result<String> {
        Ok(match self {
            Self::Local(folder) => folder.canonicalize()?.join(name).display().to_string(),
            Self::Remote { bucket, prefix, .. } => {
                format!("{bucket}{}", under(prefix, name))
            }
        })
    }

    /// Read a whole file. Only use this for small files such as store.json.
    pub async fn read(&self, name: &str) -> Result<Vec<u8>> {
        match self {
            Self::Local(folder) => {
                let path = folder.join(name);
                std::fs::read(&path).with_context(|| path.display().to_string())
            }
            Self::Remote { prefix, client, .. } => {
                let key = under(prefix, name);
                let found = client.get(&key).await.with_context(|| key.to_string())?;
                Ok(found.bytes().await?.to_vec())
            }
        }
    }

    pub async fn pieces(&self, name: &str) -> Result<PieceFile> {
        Ok(match self {
            Self::Local(folder) => PieceFile::open(&folder.join(name))?,
            Self::Remote { prefix, client, .. } => {
                let key = under(prefix, name);
                let size = client.head(&key).await?.size;
                ensure!(size > 0, "{key} is empty");
                PieceFile::open_remote(client.clone(), key, size).await?
            }
        })
    }
}

/// `name` can contain folders, such as `parts/3/steps.parquet`.
fn under(prefix: &Key, name: &str) -> Key {
    name.split('/')
        .fold(prefix.clone(), |key, part| key.join(part))
}

/// Files on S3 never change while we read them. Ask for each file's size once, because
/// every question costs a round trip. Refuse every write.
#[derive(Debug)]
struct Fixed {
    inner: Arc<dyn ObjectStore>,
    known: Mutex<HashMap<Key, ObjectMeta>>,
}

impl fmt::Display for Fixed {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "read-only {}", self.inner)
    }
}

fn read_only<T>() -> object_store::Result<T> {
    Err(object_store::Error::NotSupported {
        source: "A store on S3 is read-only".into(),
    })
}

#[async_trait]
impl ObjectStore for Fixed {
    async fn get_opts(&self, key: &Key, options: GetOptions) -> object_store::Result<GetResult> {
        // A plain question about the file, with no version or condition.
        if options.head
            && options.range.is_none()
            && options.version.is_none()
            && options.if_match.is_none()
            && options.if_none_match.is_none()
            && options.if_modified_since.is_none()
            && options.if_unmodified_since.is_none()
            && options.extensions.is_empty()
        {
            let known = self.known.lock().expect("no panic here").get(key).cloned();
            let meta = match known {
                Some(meta) => meta,
                None => {
                    let meta = self.inner.get_opts(key, options).await?.meta;
                    let mut known = self.known.lock().expect("no panic here");
                    known.insert(key.clone(), meta.clone());
                    meta
                }
            };
            return Ok(GetResult {
                payload: GetResultPayload::Stream(futures::stream::empty().boxed()),
                range: 0..meta.size,
                meta,
                attributes: Default::default(),
            });
        }
        self.inner.get_opts(key, options).await
    }

    async fn get_ranges(
        &self,
        key: &Key,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.inner.get_ranges(key, ranges).await
    }

    fn list(&self, prefix: Option<&Key>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Key>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn put_opts(
        &self,
        _: &Key,
        _: PutPayload,
        _: PutOptions,
    ) -> object_store::Result<PutResult> {
        read_only()
    }

    async fn put_multipart_opts(
        &self,
        _: &Key,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        read_only()
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, object_store::Result<Key>>,
    ) -> BoxStream<'static, object_store::Result<Key>> {
        futures::stream::once(async { read_only() }).boxed()
    }

    async fn copy_opts(&self, _: &Key, _: &Key, _: CopyOptions) -> object_store::Result<()> {
        read_only()
    }
}
