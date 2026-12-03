use crate::synthetic::{TpchSkewOptions, TsbsDevopsOptions, VectorSearchOptions};

#[derive(Debug, Clone, PartialEq, Default)]
#[non_exhaustive]
pub enum GeneratorOptions {
    #[default]
    Default,
    TpchSkew(TpchSkewOptions),
    VectorSearch(VectorSearchOptions),
    TsbsDevops(TsbsDevopsOptions),
}

impl GeneratorOptions {
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::TpchSkew(_) => "tpch_skew",
            Self::VectorSearch(_) => "vector_search",
            Self::TsbsDevops(_) => "tsbs_devops",
        }
    }

    pub(crate) fn tpch_skew(&self) -> TpchSkewOptions {
        match self {
            Self::TpchSkew(options) => *options,
            _ => TpchSkewOptions::default(),
        }
    }

    pub(crate) fn vector_search(&self) -> VectorSearchOptions {
        match self {
            Self::VectorSearch(options) => *options,
            _ => VectorSearchOptions::default(),
        }
    }

    pub(crate) fn tsbs_devops(&self) -> TsbsDevopsOptions {
        match self {
            Self::TsbsDevops(options) => *options,
            _ => TsbsDevopsOptions::default(),
        }
    }
}
