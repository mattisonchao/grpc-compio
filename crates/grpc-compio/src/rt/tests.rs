#[test]
fn test_name_is_the_calling_function() {
    fn name_in_case() -> &'static str {
        fn of<F>(_: &F) -> &'static str {
            super::test_name::<F>()
        }
        of(&|| ())
    }
    assert_eq!(
        name_in_case(),
        "rt::tests::test_name_is_the_calling_function::name_in_case"
    );
}
