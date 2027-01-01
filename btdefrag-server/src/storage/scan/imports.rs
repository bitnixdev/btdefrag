//! Explicit imports have no discovery lease. Only the catalog can register a
//! prepared page, so an intervening removal can discard all unpublished work.
use super::*;
use futures::stream::BoxStream;

pub(crate) type Import = BoxStream<'static, Result<Vec<PreparedFile>>>;

pub(super) fn walk(
    dirs: Vec<String>,
    include_dotfiles: bool,
) -> impl Iterator<Item = walkdir::Result<(PathBuf, u64)>> {
    dirs.into_iter().flat_map(move |dir| {
        WalkDir::new(dir)
            .follow_links(false)
            .into_iter()
            .filter_entry(move |e| {
                include_dotfiles
                    || e.depth() == 0
                    || !e.file_name().to_string_lossy().starts_with('.')
            })
            .filter_map(|entry| match entry {
                Ok(e) if e.file_type().is_file() => {
                    Some(e.metadata().map(|m| (e.into_path(), m.len())))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            })
    })
}

impl DirectoryScan {
    pub(crate) fn import(self, dirs: Vec<String>) -> Result<Import> {
        let concurrency = self.capacity.concurrency()?;
        // Return the iterator after each page. Never park a blocking thread
        // on a full channel: hashing can require the very same thread.
        let paths = async_stream::try_stream! {
            let mut entries=walk(dirs,false);
            loop{
                let (rest,page)=tokio::task::spawn_blocking(move||{
                    let page=entries.by_ref().take(128).collect::<Vec<_>>();
                    (entries,page)
                }).await.context("attachment walk failed")?;
                entries=rest;
                if page.is_empty(){break}
                for item in page{
                    match item{
                        Ok((path,len))=>yield (path,len,None),
                        Err(error)=>log::warn!("attachment walk: {error}"),
                    }
                }
            }
        };
        let work = work::scheduled(
            paths.boxed(),
            self.file_store,
            Arc::new(ScanHashes::new(self.capacity)),
            concurrency,
            None,
            Default::default(),
        );
        Ok(async_stream::try_stream!{
            let pages=tokio_stream::StreamExt::chunks_timeout(work,32,Duration::from_millis(100));
            tokio::pin!(pages);
            while let Some(page)=pages.next().await{
                let mut files=Vec::with_capacity(page.len());
                for entry in page{
                    let (path,_,file)=entry?;
                    match file{
                        Ok(work::Preparation::File(file))=>files.push(file),
                        Ok(work::Preparation::Current(_))=>unreachable!("imports have no discovery run"),
                        Err(error)=>log::warn!("attachment preparation {}: {error:#}",path.display()),
                    }
                }
                if !files.is_empty(){yield files;}
            }
        }.boxed())
    }
}
