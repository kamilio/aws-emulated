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
