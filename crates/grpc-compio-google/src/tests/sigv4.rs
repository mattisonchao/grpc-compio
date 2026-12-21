//! AWS Signature Version 4 against gRPC C++'s `aws_request_signer_test`
//! vectors, calendar dates, and C++'s URL encoding.

use http::Uri;

use crate::external::cpp_url_encode;
use crate::sigv4::{self, AwsKeys};
use crate::time::{civil_from_days, days_from_civil, parse_rfc3339};

const AMZ_KEY_ID: &str = "ASIARD4OQDT6A77FR3CL";
const AMZ_SECRET: &str = "Y8AfSaucF37G4PpvfguKZ3/l7Id4uocLXxX0+VTx";
const AMZ_TOKEN: &str = include_str!("../../tests/data/aws-test-token.txt");
const AMZ_DATE: &str = "20200811T065522Z";

fn authorization(
    keys: &AwsKeys,
    method: &str,
    url: &str,
    region: &str,
    extra: &[(&str, &str)],
    date: &str,
) -> String {
    let uri: Uri = url.parse().unwrap();
    sigv4::sign(keys, method, &uri, region, "", extra, date)["Authorization"].clone()
}

fn amz_keys(token: bool) -> AwsKeys {
    AwsKeys {
        access_key_id: AMZ_KEY_ID.to_owned(),
        secret_access_key: AMZ_SECRET.to_owned(),
        token: token.then(|| AMZ_TOKEN.trim().to_owned()),
    }
}

#[test]
fn sigv4_matches_aws_and_cpp_vectors() {
    let official = AwsKeys {
        access_key_id: "AKIDEXAMPLE".to_owned(),
        secret_access_key: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY".to_owned(),
        token: None,
    };
    assert_eq!(
        authorization(
            &official,
            "GET",
            "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08",
            "us-east-1",
            &[(
                "content-type",
                "application/x-www-form-urlencoded; charset=utf-8"
            )],
            "20150830T123600Z",
        ),
        "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/iam/aws4_request, \
         SignedHeaders=content-type;host;x-amz-date, \
         Signature=5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
    );
    let cases = [
        (
            "GET",
            "https://ec2.us-east-2.amazonaws.com?Action=DescribeRegions&Version=2013-10-15",
            true,
            "ec2",
            "host;x-amz-date;x-amz-security-token",
            "631ea80cddfaa545fdadb120dc92c9f18166e38a5c47b50fab9fce476e022855",
        ),
        (
            "POST",
            "https://sts.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
            true,
            "sts",
            "host;x-amz-date;x-amz-security-token",
            "73452984e4a880ffdc5c392355733ec3f5ba310d5e0609a89244440cadfe7a7a",
        ),
        (
            "POST",
            "https://sts-fips.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
            true,
            "sts",
            "host;x-amz-date;x-amz-security-token",
            "dc64d2d5b33786e97de10de5a82428f1e79cbc69d6ec3d450780f29b20eaa43f",
        ),
        (
            "POST",
            "https://sts.us-east-2.amazonaws.com?Action=GetCallerIdentity&Version=2011-06-15",
            false,
            "sts",
            "host;x-amz-date",
            "d095ba304919cd0d5570ba8a3787884ee78b860f268ed040ba23831d55536d56",
        ),
    ];
    for (method, url, token, service, signed, signature) in cases {
        assert_eq!(
            authorization(&amz_keys(token), method, url, "us-east-2", &[], AMZ_DATE),
            format!(
                "AWS4-HMAC-SHA256 Credential={AMZ_KEY_ID}/20200811/us-east-2/{service}/aws4_request, \
                 SignedHeaders={signed}, Signature={signature}"
            ),
            "{url}"
        );
    }
    // An empty session token is no token, as in C++.
    let empty = AwsKeys {
        token: Some(String::new()),
        ..amz_keys(false)
    };
    let headers = sigv4::sign(
        &empty,
        "POST",
        &"https://sts.x.amazonaws.com".parse().unwrap(),
        "r",
        "",
        &[],
        AMZ_DATE,
    );
    assert!(!headers.contains_key("x-amz-security-token"));
}

#[test]
fn dates() {
    assert_eq!(sigv4::amz_date(1_597_128_922), "20200811T065522Z");
    assert_eq!(sigv4::amz_date(0), "19700101T000000Z");
    for days in [-800_000, -1, 0, 59, 60, 365, 11_016, 20_000, 2_932_896] {
        let (y, m, d) = civil_from_days(days);
        assert_eq!(days_from_civil(y, m, d), days, "{y}-{m}-{d}");
    }
    assert_eq!(civil_from_days(0), (1970, 1, 1));
    assert_eq!(civil_from_days(11_016), (2000, 2, 29));
    assert_eq!(parse_rfc3339("2026-12-20T10:00:00Z"), Some(1_797_760_800));
    assert_eq!(
        parse_rfc3339("2026-12-20t10:00:00.123456z"),
        Some(1_797_760_800)
    );
    assert_eq!(
        parse_rfc3339("2026-12-20T11:30:00+01:30"),
        Some(1_797_760_800)
    );
    assert_eq!(
        parse_rfc3339("2026-12-20T08:00:00-02:00"),
        Some(1_797_760_800)
    );
    for bad in [
        "",
        "2026-12-20 10:00:00Z",
        "2026/12/20T10:00:00Z",
        "2026-12-20T10-00:00Z",
        "2026-12-20T10:00-00Z",
        "2026-12-20T10:00:00",
        "2026-12-20T10:00:00.Z",
        "2026-12-20T10:00:00+0100",
        "2026-12-20T10:00:00+24:00",
        "2026-12-20T10:00:00+01:60",
        "2026-12-20T10:00:00+aa:00",
        "2026-12-20T10:00:00+01:aa",
        "2026-12-20T10:00:00X",
        "2026-13-20T10:00:00Z",
        "2026-12-32T10:00:00Z",
        "2026-12-20T24:00:00Z",
        "2026-12-20T10:60:00Z",
        "2026-12-20T10:00:61Z",
        "202a-12-20T10:00:00Z",
        "+026-12-20T10:00:00Z",
    ] {
        assert_eq!(parse_rfc3339(bad), None, "{bad}");
    }
}

#[test]
fn url_encoding_is_cpps() {
    assert_eq!(
        cpp_url_encode("aZ09-_!'()*~. /:{}\"é"),
        "aZ09-_!'()*~.%20%2F%3A%7B%7D%22%C3%A9"
    );
}

/// A URI with no path signs as the root path `/`, as AWS canonicalizes it.
#[test]
fn an_empty_path_signs_as_the_root() {
    let keys = amz_keys(false);
    assert_eq!(
        authorization(
            &keys,
            "GET",
            "sts.amazonaws.com",
            "us-east-1",
            &[],
            AMZ_DATE
        ),
        authorization(
            &keys,
            "GET",
            "https://sts.amazonaws.com/",
            "us-east-1",
            &[],
            AMZ_DATE
        ),
    );
}
