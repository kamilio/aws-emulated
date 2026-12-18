use super::*;

// Country codes and names from tzdata iso3166.tab (2025-07-01), public domain
// as clarified by Arthur David Olson on 2009-05-17. US uses the API's name.
const COUNTRIES: &str = "AD	Andorra
AE	United Arab Emirates
AF	Afghanistan
AG	Antigua & Barbuda
AI	Anguilla
AL	Albania
AM	Armenia
AO	Angola
AQ	Antarctica
AR	Argentina
AS	Samoa (American)
AT	Austria
AU	Australia
AW	Aruba
AX	Åland Islands
AZ	Azerbaijan
BA	Bosnia & Herzegovina
BB	Barbados
BD	Bangladesh
BE	Belgium
BF	Burkina Faso
BG	Bulgaria
BH	Bahrain
BI	Burundi
BJ	Benin
BL	St Barthelemy
BM	Bermuda
BN	Brunei
BO	Bolivia
BQ	Caribbean NL
BR	Brazil
BS	Bahamas
BT	Bhutan
BV	Bouvet Island
BW	Botswana
BY	Belarus
BZ	Belize
CA	Canada
CC	Cocos (Keeling) Islands
CD	Congo (Dem. Rep.)
CF	Central African Rep.
CG	Congo (Rep.)
CH	Switzerland
CI	Côte d’Ivoire
CK	Cook Islands
CL	Chile
CM	Cameroon
CN	China
CO	Colombia
CR	Costa Rica
CU	Cuba
CV	Cape Verde
CW	Curaçao
CX	Christmas Island
CY	Cyprus
CZ	Czech Republic
DE	Germany
DJ	Djibouti
DK	Denmark
DM	Dominica
DO	Dominican Republic
DZ	Algeria
EC	Ecuador
EE	Estonia
EG	Egypt
EH	Western Sahara
ER	Eritrea
ES	Spain
ET	Ethiopia
FI	Finland
FJ	Fiji
FK	Falkland Islands
FM	Micronesia
FO	Faroe Islands
FR	France
GA	Gabon
GB	United Kingdom
GD	Grenada
GE	Georgia
GF	French Guiana
GG	Guernsey
GH	Ghana
GI	Gibraltar
GL	Greenland
GM	Gambia
GN	Guinea
GP	Guadeloupe
GQ	Equatorial Guinea
GR	Greece
GS	South Georgia & the South Sandwich Islands
GT	Guatemala
GU	Guam
GW	Guinea-Bissau
GY	Guyana
HK	Hong Kong
HM	Heard Island & McDonald Islands
HN	Honduras
HR	Croatia
HT	Haiti
HU	Hungary
ID	Indonesia
IE	Ireland
IL	Israel
IM	Isle of Man
IN	India
IO	British Indian Ocean Territory
IQ	Iraq
IR	Iran
IS	Iceland
IT	Italy
JE	Jersey
JM	Jamaica
JO	Jordan
JP	Japan
KE	Kenya
KG	Kyrgyzstan
KH	Cambodia
KI	Kiribati
KM	Comoros
KN	St Kitts & Nevis
KP	Korea (North)
KR	Korea (South)
KW	Kuwait
KY	Cayman Islands
KZ	Kazakhstan
LA	Laos
LB	Lebanon
LC	St Lucia
LI	Liechtenstein
LK	Sri Lanka
LR	Liberia
LS	Lesotho
LT	Lithuania
LU	Luxembourg
LV	Latvia
LY	Libya
MA	Morocco
MC	Monaco
MD	Moldova
ME	Montenegro
MF	St Martin (French)
MG	Madagascar
MH	Marshall Islands
MK	North Macedonia
ML	Mali
MM	Myanmar (Burma)
MN	Mongolia
MO	Macau
MP	Northern Mariana Islands
MQ	Martinique
MR	Mauritania
MS	Montserrat
MT	Malta
MU	Mauritius
MV	Maldives
MW	Malawi
MX	Mexico
MY	Malaysia
MZ	Mozambique
NA	Namibia
NC	New Caledonia
NE	Niger
NF	Norfolk Island
NG	Nigeria
NI	Nicaragua
NL	Netherlands
NO	Norway
NP	Nepal
NR	Nauru
NU	Niue
NZ	New Zealand
OM	Oman
PA	Panama
PE	Peru
PF	French Polynesia
PG	Papua New Guinea
PH	Philippines
PK	Pakistan
PL	Poland
PM	St Pierre & Miquelon
PN	Pitcairn
PR	Puerto Rico
PS	Palestine
PT	Portugal
PW	Palau
PY	Paraguay
QA	Qatar
RE	Réunion
RO	Romania
RS	Serbia
RU	Russia
RW	Rwanda
SA	Saudi Arabia
SB	Solomon Islands
SC	Seychelles
SD	Sudan
SE	Sweden
SG	Singapore
SH	St Helena
SI	Slovenia
SJ	Svalbard & Jan Mayen
SK	Slovakia
SL	Sierra Leone
SM	San Marino
SN	Senegal
SO	Somalia
SR	Suriname
SS	South Sudan
ST	Sao Tome & Principe
SV	El Salvador
SX	St Maarten (Dutch)
SY	Syria
SZ	Eswatini (Swaziland)
TC	Turks & Caicos Is
TD	Chad
TF	French S. Terr.
TG	Togo
TH	Thailand
TJ	Tajikistan
TK	Tokelau
TL	East Timor
TM	Turkmenistan
TN	Tunisia
TO	Tonga
TR	Turkey
TT	Trinidad & Tobago
TV	Tuvalu
TW	Taiwan
TZ	Tanzania
UA	Ukraine
UG	Uganda
UM	US minor outlying islands
US	USA
UY	Uruguay
UZ	Uzbekistan
VA	Vatican City
VC	St Vincent
VE	Venezuela
VG	Virgin Islands (UK)
VI	Virgin Islands (US)
VN	Vietnam
VU	Vanuatu
WF	Wallis & Futuna
WS	Samoa (western)
YE	Yemen
YT	Mayotte
ZA	South Africa
ZM	Zambia
ZW	Zimbabwe";

const CONTINENTS: &str = "AF	Africa
AN	Antarctica
AS	Asia
EU	Europe
NA	North America
OC	Oceania
SA	South America";

const STATES: &str = "AL	Alabama
AK	Alaska
AZ	Arizona
AR	Arkansas
CA	California
CO	Colorado
CT	Connecticut
DE	Delaware
DC	District of Columbia
FL	Florida
GA	Georgia
HI	Hawaii
ID	Idaho
IL	Illinois
IN	Indiana
IA	Iowa
KS	Kansas
KY	Kentucky
LA	Louisiana
ME	Maine
MD	Maryland
MA	Massachusetts
MI	Michigan
MN	Minnesota
MS	Mississippi
MO	Missouri
MT	Montana
NE	Nebraska
NV	Nevada
NH	New Hampshire
NJ	New Jersey
NM	New Mexico
NY	New York
NC	North Carolina
ND	North Dakota
OH	Ohio
OK	Oklahoma
OR	Oregon
PA	Pennsylvania
RI	Rhode Island
SC	South Carolina
SD	South Dakota
TN	Tennessee
TX	Texas
UT	Utah
VT	Vermont
VA	Virginia
WA	Washington
WV	West Virginia
WI	Wisconsin
WY	Wyoming";

fn entries(data: &str) -> impl Iterator<Item = (&str, &str)> {
    data.lines().filter_map(|line| line.split_once('\t'))
}

fn locations() -> Vec<Value> {
    let mut rows = Vec::new();
    for (code, name) in entries(COUNTRIES) {
        rows.push(json!({"CountryCode":code,"CountryName":name}));
        if code == "US" {
            for (state, name) in entries(STATES) {
                rows.push(json!({"CountryCode":"US","CountryName":"USA",
                    "SubdivisionCode":state,"SubdivisionName":name}));
            }
        }
    }
    for (code, name) in entries(CONTINENTS) {
        rows.push(json!({"ContinentCode":code,"ContinentName":name}));
    }
    rows
}

fn selector<'a>(query: &'a Value, listing: bool) -> Result<(&'a str, &'a str, &'a str), Error> {
    let keys = if listing {
        [
            "startcontinentcode",
            "startcountrycode",
            "startsubdivisioncode",
        ]
    } else {
        ["continentcode", "countrycode", "subdivisioncode"]
    };
    for key in keys {
        if let Some(value) = query.get(key) {
            let code = value
                .as_str()
                .ok_or_else(|| invalid("Invalid location code"))?;
            if code.len() != 2 || !code.bytes().all(|c| c.is_ascii_uppercase()) {
                return Err(invalid("Location codes must be two uppercase letters"));
            }
        }
    }
    let continent = text(query, keys[0]);
    let country = text(query, keys[1]);
    let subdivision = text(query, keys[2]);
    if (!continent.is_empty() && (!country.is_empty() || !subdivision.is_empty()))
        || (!subdivision.is_empty() && country != "US")
        || (!listing && continent.is_empty() && country.is_empty())
    {
        return Err(invalid(
            "Specify a continent or a country, with subdivisions only for US",
        ));
    }
    Ok((continent, country, subdivision))
}

fn matches(row: &Value, codes: (&str, &str, &str)) -> bool {
    (
        text(row, "ContinentCode"),
        text(row, "CountryCode"),
        text(row, "SubdivisionCode"),
    ) == codes
}

pub(super) fn get(query: &Value) -> Result<Value, Error> {
    let codes = selector(query, false)?;
    let row = locations()
        .into_iter()
        .find(|row| matches(row, codes))
        .ok_or_else(|| {
            let mut error = Error::new(
                "NoSuchGeoLocation",
                "The specified geographic location does not exist",
            );
            error.status = StatusCode::NOT_FOUND;
            error
        })?;
    Ok(json!({"GeoLocationDetails":row}))
}

pub(super) fn list_locations(query: &Value) -> Result<Value, Error> {
    let codes = selector(query, true)?;
    let max = integer(query, "maxitems", 100, 300)? as usize;
    if max == 0 {
        return Err(invalid("MaxItems must be between 1 and 300"));
    }
    let rows = locations();
    let start = if codes == ("", "", "") {
        0
    } else {
        rows.iter()
            .position(|row| matches(row, codes))
            .ok_or_else(|| invalid("Unknown starting geographic location"))?
    };
    let end = (start + max).min(rows.len());
    let mut result = json!({"GeoLocationDetailsList":rows[start..end],
        "IsTruncated":end < rows.len(),"MaxItems":max.to_string()});
    if let Some(next) = rows.get(end) {
        for key in ["ContinentCode", "CountryCode", "SubdivisionCode"] {
            if let Some(value) = next.get(key) {
                result[format!("Next{key}")] = value.clone();
            }
        }
    }
    Ok(result)
}

pub(super) fn canonical(location: &Value) -> Result<Value, Error> {
    let bad = || {
        Error::new(
            "InvalidChangeBatch",
            "Specify a valid continent, country or US subdivision",
        )
    };
    let fields = location.as_object().ok_or_else(bad)?;
    let country = text(location, "CountryCode");
    let valid = match (fields.len(), country) {
        (1, "") => entries(CONTINENTS).any(|(code, _)| code == location["ContinentCode"]),
        (1, code) => code == "*" || entries(COUNTRIES).any(|(c, _)| c == code),
        (2, "US") => entries(STATES).any(|(code, _)| code == location["SubdivisionCode"]),
        _ => false,
    };
    if !valid {
        return Err(bad());
    }
    Ok(location.clone())
}

#[derive(Default)]
pub(super) struct Origin {
    country: String,
    state: String,
    continent: &'static str,
}

impl Origin {
    pub(super) fn new(country: &str, state: &str) -> Self {
        let continent = match country {
            "AO" | "BF" | "BI" | "BJ" | "BW" | "CD" | "CF" | "CG" | "CI" | "CM" | "CV" | "DJ"
            | "DZ" | "EG" | "EH" | "ER" | "ET" | "GA" | "GH" | "GM" | "GN" | "GQ" | "GW" | "KE"
            | "KM" | "LR" | "LS" | "LY" | "MA" | "MG" | "ML" | "MR" | "MU" | "MW" | "MZ" | "NA"
            | "NE" | "NG" | "RE" | "RW" | "SC" | "SD" | "SH" | "SL" | "SN" | "SO" | "SS" | "ST"
            | "SZ" | "TD" | "TG" | "TN" | "TZ" | "UG" | "YT" | "ZA" | "ZM" | "ZW" => "AF",
            "AQ" | "BV" | "GS" | "HM" | "TF" => "AN",
            "AE" | "AF" | "AM" | "AZ" | "BD" | "BH" | "BN" | "BT" | "CC" | "CN" | "CX" | "CY"
            | "GE" | "HK" | "ID" | "IL" | "IN" | "IO" | "IQ" | "IR" | "JO" | "JP" | "KG" | "KH"
            | "KP" | "KR" | "KW" | "KZ" | "LA" | "LB" | "LK" | "MM" | "MN" | "MO" | "MV" | "MY"
            | "NP" | "OM" | "PH" | "PK" | "PS" | "QA" | "SA" | "SG" | "SY" | "TH" | "TJ" | "TL"
            | "TM" | "TR" | "TW" | "UZ" | "VN" | "YE" => "AS",
            "AD" | "AL" | "AT" | "AX" | "BA" | "BE" | "BG" | "BY" | "CH" | "CZ" | "DE" | "DK"
            | "EE" | "ES" | "FI" | "FO" | "FR" | "GB" | "GG" | "GI" | "GR" | "HR" | "HU" | "IE"
            | "IM" | "IS" | "IT" | "JE" | "LI" | "LT" | "LU" | "LV" | "MC" | "MD" | "ME" | "MK"
            | "MT" | "NL" | "NO" | "PL" | "PT" | "RO" | "RS" | "RU" | "SE" | "SI" | "SJ" | "SK"
            | "SM" | "UA" | "VA" => "EU",
            "AG" | "AI" | "AW" | "BB" | "BL" | "BM" | "BQ" | "BS" | "BZ" | "CA" | "CR" | "CU"
            | "CW" | "DM" | "DO" | "GD" | "GL" | "GP" | "GT" | "HN" | "HT" | "JM" | "KN" | "KY"
            | "LC" | "MF" | "MQ" | "MS" | "MX" | "NI" | "PA" | "PM" | "PR" | "SV" | "SX" | "TC"
            | "TT" | "US" | "VC" | "VG" | "VI" => "NA",
            "AS" | "AU" | "CK" | "FJ" | "FM" | "GU" | "KI" | "MH" | "MP" | "NC" | "NF" | "NR"
            | "NU" | "NZ" | "PF" | "PG" | "PN" | "PW" | "SB" | "TK" | "TO" | "TV" | "UM" | "VU"
            | "WF" | "WS" => "OC",
            "AR" | "BO" | "BR" | "CL" | "CO" | "EC" | "FK" | "GF" | "GY" | "PE" | "PY" | "SR"
            | "UY" | "VE" => "SA",
            _ => "",
        };
        Self {
            country: country.into(),
            state: state.into(),
            continent,
        }
    }

    pub(super) fn rank(&self, location: &Value) -> u8 {
        if location["CountryCode"] == "*" {
            return 1;
        }
        if location["ContinentCode"] == self.continent {
            return 2;
        }
        if location["CountryCode"] != self.country {
            return 0;
        }
        if location.get("SubdivisionCode").is_none() {
            return 3;
        }
        if location["SubdivisionCode"] == self.state {
            4
        } else {
            0
        }
    }
}

// RFC 8805 country and subdivision columns. Never infer a location more
// specific than the resolver's EDNS client subnet prefix.
pub(super) fn origin(region: &str, subnet: Option<ipnet::IpNet>) -> &'static Origin {
    static FEED: std::sync::LazyLock<BTreeMap<ipnet::IpNet, Origin>> =
        std::sync::LazyLock::new(|| {
            let mut entries = BTreeMap::new();
            if let Some(path) = std::env::var_os("AWS_MOCK_ROUTE53_GEOFEED") {
                let data = match std::fs::read_to_string(path) {
                    Ok(data) => data,
                    Err(error) => {
                        eprintln!("Cannot load AWS_MOCK_ROUTE53_GEOFEED: {error}");
                        return entries;
                    }
                };
                for line in data.lines() {
                    let mut fields = line.split(',').map(str::trim);
                    let Some(net) = fields.next().and_then(|s| s.parse::<ipnet::IpNet>().ok())
                    else {
                        continue;
                    };
                    let Some(country) = fields.next() else {
                        continue;
                    };
                    let state = fields
                        .next()
                        .and_then(|s| s.strip_prefix("US-"))
                        .unwrap_or("");
                    entries.insert(net.trunc(), Origin::new(country, state));
                }
            }
            entries
        });
    static UNKNOWN: std::sync::LazyLock<Origin> = std::sync::LazyLock::new(Origin::default);
    if let Some(mut network) = subnet {
        while !FEED.is_empty() {
            if let Some(origin) = FEED.get(&network) {
                return origin;
            }
            let Some(parent) = network.supernet() else {
                break;
            };
            network = parent;
        }
        return &UNKNOWN;
    }
    static REGIONS: std::sync::LazyLock<BTreeMap<&str, Origin>> = std::sync::LazyLock::new(|| {
        [
            ("us-east-1", "US", "VA"),
            ("us-east-2", "US", "OH"),
            ("us-west-1", "US", "CA"),
            ("us-west-2", "US", "OR"),
            ("us-gov-east-1", "US", "VA"),
            ("us-gov-west-1", "US", "OR"),
            ("ca-central-1", "CA", ""),
            ("ca-west-1", "CA", ""),
            ("mx-central-1", "MX", ""),
            ("af-south-1", "ZA", ""),
            ("sa-east-1", "BR", ""),
            ("ap-east-1", "HK", ""),
            ("ap-east-2", "TW", ""),
            ("ap-northeast-1", "JP", ""),
            ("ap-northeast-2", "KR", ""),
            ("ap-northeast-3", "JP", ""),
            ("ap-south-1", "IN", ""),
            ("ap-south-2", "IN", ""),
            ("ap-southeast-1", "SG", ""),
            ("ap-southeast-2", "AU", ""),
            ("ap-southeast-3", "ID", ""),
            ("ap-southeast-4", "AU", ""),
            ("ap-southeast-5", "MY", ""),
            ("ap-southeast-6", "NZ", ""),
            ("ap-southeast-7", "TH", ""),
            ("cn-north-1", "CN", ""),
            ("cn-northwest-1", "CN", ""),
            ("eu-central-1", "DE", ""),
            ("eu-central-2", "CH", ""),
            ("eu-north-1", "SE", ""),
            ("eu-south-1", "IT", ""),
            ("eu-south-2", "ES", ""),
            ("eu-west-1", "IE", ""),
            ("eu-west-2", "GB", ""),
            ("eu-west-3", "FR", ""),
            ("eusc-de-east-1", "DE", ""),
            ("il-central-1", "IL", ""),
            ("me-central-1", "AE", ""),
            ("me-south-1", "BH", ""),
        ]
        .into_iter()
        .map(|(r, c, s)| (r, Origin::new(c, s)))
        .collect()
    });
    REGIONS.get(region).unwrap_or(&UNKNOWN)
}
