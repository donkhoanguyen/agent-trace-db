//! Where a store lives: a local folder or a prefix in an S3 bucket.
//!
//! S3 settings come from the usual variables: `AWS_ACCESS_KEY_ID`,
//! `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` and, for another service, `AWS_ENDPOINT_URL`.
//! A store on S3 is read-only. Readers fetch byte ranges, never whole data files.
use anyhow::{Context, Result, ensure};
use datafusion::prelude::SessionContext;
use object_store::aws::AmazonS3Builder;
use object_store::{ObjectStore, ObjectStoreExt, path::Path as Key};
use std::path::PathBuf;
use std::sync::Arc;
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
        if endpoint.is_some_and(|address| address.starts_with("http://")) {
            settings = settings.with_allow_http(true);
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
            client,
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
