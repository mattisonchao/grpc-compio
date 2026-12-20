macro_rules! bail {
    ($($t:tt)*) => {
        return Err($crate::resource::ValidationError::new(format!($($t)*)))
    };
}
pub(crate) use bail;
