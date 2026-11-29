use rusqlite::{Error, Result, Row, RowIndex};

pub(crate) fn get_u64(row: &Row<'_>, index: impl RowIndex) -> Result<u64> {
    let index = index.idx(row.as_ref())?;
    let value: i64 = row.get(index)?;
    u64::try_from(value).map_err(|_| Error::IntegralValueOutOfRange(index, value))
}

pub(crate) fn get_optional_u64(row: &Row<'_>, index: impl RowIndex) -> Result<Option<u64>> {
    let index = index.idx(row.as_ref())?;
    row.get::<_, Option<i64>>(index)?
        .map(|value| u64::try_from(value).map_err(|_| Error::IntegralValueOutOfRange(index, value)))
        .transpose()
}

pub(crate) fn bind_u64(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))
}
