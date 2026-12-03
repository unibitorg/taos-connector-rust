use super::*;

impl Dsn {
    pub fn from_regex(input: &str) -> Result<Self, DsnError> {
        // lazy_static::lazy_static! {
        //     static ref RE: Regex = Regex::new(r"(?x)
        //         (?P<driver>[\w.-]+)(\+(?P<protocol>[^@/?\#]+))?: # abc
        //         (
        //             //((?P<username>[\w\s\-_%.]+)?(:(?P<password>[^@/?\#]+))?@)? # for authorization
        //                 (((?P<protocol2>[\w\s.-]+)\()?
        //                     (?P<addr>[\w\-_%.:]*(:\d{0,5})?(,[\w\-:_.]*(:\d{0,5})?)*)  # for addresses
        //                 \)?)?
        //                 (/(?P<subject>[\w\s%$@.,/-]+)?)?                             # for subject
        //             |
        //             # url-like dsn
        //             //((?P<username>[\w\s\-_%.]+)?(:(?P<password>[^@/?\#]+))?@)? # for authorization
        //                 (((?P<protocol2>[\w\s.-]+)\()?
        //                     (?P<addr>[\w\-_%.:]*(:\d{0,5})?(,[\w\-:_.]*(:\d{0,5})?)*)?  # for addresses
        //                 \)?)?
        //                 (/(?P<subject>[\w\s%$@.,/-]+)?)?                             # for subject
        //             | # or
        //             # path-like dsn
        //             (?P<path>([\\/.~]$|/\s*\w+[\w\s %$@*:,.\\\-/ _\(\)\[\]{}（）【】｛｝]*|[\.~\w\s]?[\w\s %$@*:,.\\\-/ _\(\)\[\]{}（）【】｛｝]+))
        //         ) # abc
        //         (\?(?P<params>(?s:.)*))?").unwrap();
        // }

        if !input.contains(':') {
            return Err(DsnError::NoColonFound(input.to_string()));
        }

        let (driver, conf) = input.split_once(':').unwrap();

        let (driver, protocol) = if let Some((driver, protocol)) = driver.split_once('+') {
            (driver.to_string(), Some(protocol.to_string()))
        } else {
            (driver.to_string(), None)
        };

        #[inline]
        fn percent_decode(encoded: String) -> String {
            decode(&encoded).map(|s| s.to_string()).unwrap_or(encoded)
        }
        type ParsedAddr = (Option<String>, Option<String>, Option<String>, Vec<Address>);
        fn parse_single_addr(addr: &str) -> Result<Option<Address>, DsnError> {
            lazy_static::lazy_static! {
                static ref AT_SINGLE_ADDR_WITH_PORT_REGEX: Regex = Regex::new(r"^(\[[0-9a-fA-F:]+\]|[\w\-_%.]*)(:(\d{0,5}))?$").unwrap();
            }
            if addr.is_empty() {
                return Ok(None);
            }
            if let Some(cap) = AT_SINGLE_ADDR_WITH_PORT_REGEX.captures(addr) {
                let host = cap
                    .get(1)
                    .and_then(|s| {
                        let s = s.as_str();
                        if s.is_empty() {
                            None
                        } else {
                            Some(s.to_string())
                        }
                    })
                    .map(percent_decode);
                let port = cap.get(3).and_then(|m| m.as_str().parse::<u16>().ok());

                match (host, port) {
                    (Some(host), Some(port)) => Ok(Some(Address::new(host, port))),
                    (Some(host), None) => {
                        if host.contains('/') {
                            Ok(Some(Address::from_path(host)))
                        } else {
                            Ok(Some(Address::from_host(host)))
                        }
                    }
                    (host, port) => Ok(Some(Address {
                        host,
                        port,
                        ..Default::default()
                    })),
                }
            } else {
                Err(DsnError::InvalidAddresses(
                    addr.to_string(),
                    "incorrect host:port format".to_string(),
                ))
            }
        }
        fn parse_addr(main: &str) -> Result<ParsedAddr, DsnError> {
            if main.trim().is_empty() {
                return Ok((None, None, None, vec![]));
            }
            let mut protocol = None;
            if let Some(at) = main
                .bytes()
                .enumerate()
                .rev()
                .find(|(_, v)| *v == b'@')
                .map(|(at, _)| at)
            {
                let (user_pass, addrs) = main.split_at(at);
                let mut addrs = addrs.strip_prefix('@').expect("strip prefix @");

                let addrs = if addrs.is_empty() {
                    vec![]
                } else {
                    lazy_static::lazy_static! {
                        static ref AT_SINGLE_ADDR_REQUIRE_PORT_REGEX: Regex = Regex::new(r"^(.+):(\d{1,5})$").unwrap();
                        static ref AT_MULTI_ADDR_REQUIRE_PORT_REGEX: Regex = Regex::new(r"^(?P<host>.+):(?P<port>\d{1,5})(,(([\w\-_%.]+)(:\d{0,5})?))*$").unwrap();
                        static ref PROTOCOL2_MULTI_ADDR_REQUIRE_PORT_REGEX: Regex = Regex::new(r"^((?P<protocol>.*)\((?P<addrs>.*)\))$").unwrap();
                    }
                    if !addrs.contains(':') {
                        vec![Address::from_host(percent_decode(addrs.to_string()))]
                    } else {
                        if let Some(cap) = PROTOCOL2_MULTI_ADDR_REQUIRE_PORT_REGEX.captures(addrs) {
                            protocol = cap
                                .name("protocol")
                                .map(|m: regex::Match<'_>| m.as_str().to_string());
                            addrs = cap.name("addrs").map(|m| m.as_str()).unwrap();
                        }
                        addrs
                            .split(',')
                            .filter_map(|addr| {
                                if addr.is_empty() {
                                    return None;
                                }
                                if let Some(port) =
                                    addr.strip_prefix(':').map(|port| port.parse::<u16>())
                                {
                                    return port
                                        .map_err(|e| {
                                            DsnError::InvalidAddresses(
                                                addr.to_string(),
                                                e.to_string(),
                                            )
                                        })
                                        .map(|port| Address {
                                            port: Some(port),
                                            ..Default::default()
                                        })
                                        .map(Some)
                                        .transpose();
                                }
                                if let Some(host) = addr.strip_suffix(':') {
                                    return Some(Ok(Address::from_host(percent_decode(
                                        host.to_string(),
                                    ))));
                                }
                                AT_SINGLE_ADDR_REQUIRE_PORT_REGEX
                                    .captures(addr)
                                    .ok_or_else(|| {
                                        DsnError::InvalidAddresses(
                                            addr.to_string(),
                                            "format error, use host:port syntax".to_string(),
                                        )
                                    })
                                    .and_then(|cap| {
                                        let host = cap
                                            .get(1)
                                            .map(|m| m.as_str().to_string())
                                            .map(percent_decode);
                                        let port = cap
                                            .get(2)
                                            .map(|m| {
                                                m.as_str().parse::<u16>().map_err(|e| {
                                                    DsnError::InvalidAddresses(
                                                        addr.to_string(),
                                                        e.to_string(),
                                                    )
                                                })
                                            })
                                            .transpose()?;
                                        Ok(Some(Address {
                                            host,
                                            port,
                                            ..Default::default()
                                        }))
                                    })
                                    .transpose()
                            })
                            .try_collect()?
                    }
                };

                let (username, password) = if let Some((user, pass)) = user_pass.split_once(':') {
                    (Some(user.to_string()), Some(pass.to_string()))
                } else {
                    (Some(user_pass.to_string()), None)
                };

                Ok((protocol, username, password, addrs))
            } else {
                lazy_static::lazy_static! {
                    static ref AT_MULTI_ADDR_WITH_PORT_REGEX: Regex = Regex::new(r"^(?P<host>\[[0-9a-fA-F:]+\]|[\w\-_%.]*)(:(?P<port>\d{0,5}))?[,(?P<addr2>(?P<host2>\[[0-9a-fA-F:]+\]|[\w\-_%.]*)(:(?P<port2>\d{0,5}))?)]*$").unwrap();
                }
                if main == ":" {
                    return Ok((protocol, None, None, vec![]));
                }
                match parse_single_addr(main) {
                    Ok(Some(addr)) => Ok((protocol, None, None, vec![addr])),
                    Ok(None) => Ok((protocol, None, None, Vec::new())),
                    Err(err) => {
                        if AT_MULTI_ADDR_WITH_PORT_REGEX.is_match(main) {
                            Ok((
                                protocol,
                                None,
                                None,
                                main.split(',')
                                    .map(|s| s.trim())
                                    .map(parse_single_addr)
                                    // .filter(|v| !v.is_ok_and(|s| s.is_none()))
                                    .filter_map_ok(|v| v)
                                    .try_collect()?,
                            ))
                        } else {
                            Err(err)
                        }
                    }
                }
            }
        }
        if conf.starts_with("//") {
            let main = conf.strip_prefix("//").expect("strip prefix");

            lazy_static::lazy_static! {
                static ref ADDR_PREFIX_REGEX: Regex = Regex::new(r"^(?P<addr>[\w\-_%.:]*(:\d{0,5})?(,[\w\-:_.]*(:\d{0,5})?)*)").unwrap();
                static ref URL_PARAMS_REGEX: Regex = Regex::new(r"^(?P<main>.*)(\?(?P<params>[^?]+))$").unwrap();
                static ref ENDS_WITH_ADDR_REGEX: Regex = Regex::new(r"@(\[[0-9a-fA-F:]+\]|[\w\-_%.])+(:\d{1,5})?(,(\[[0-9a-fA-F:]+\]|[\w\-_%.])+(:\d{1,5})?)*$").unwrap();
                static ref PARAM_WITH_AT_REGEX: Regex = Regex::new(r"\?.*=\S+$").unwrap();
            }
            let dsn = Dsn {
                driver,
                protocol,
                path: None,
                ..Default::default()
            };
            fn try_parse_url(dsn: &Dsn, main: &str, at: Option<usize>) -> Result<Dsn, DsnError> {
                let mut dsn = dsn.clone();
                let (main, params) = if let Some(at) = at {
                    let (main, params) = main.split_at(at);
                    let params = params
                        .strip_prefix('?')
                        .expect("split_at.1 must contain ?")
                        .trim();
                    if params.is_empty() {
                        (main, None)
                    } else {
                        (main, Some(params))
                    }
                } else {
                    (main, None)
                };

                if let Some(p) = params {
                    for p in p.split('&') {
                        if p.contains('=') {
                            if let Some((k, v)) = p.split_once('=') {
                                let k = urlencoding::decode(k)?;
                                let v = urlencoding::decode(v)?;
                                dsn.params.insert(k.to_string(), v.to_string());
                            }
                        } else {
                            let p = urlencoding::decode(p)?;
                            dsn.params.insert(p.to_string(), String::new());
                        }
                    }
                }

                if let Some((addr, subject)) = main.split_once('/') {
                    let (addr, subject) = (addr.trim(), subject.trim());
                    let (protocol, username, password, addresses) = parse_addr(addr)?;
                    let subject = if subject.is_empty() {
                        None
                    } else {
                        if subject.contains('?') {
                            return Err(DsnError::InvalidSpecialCharacterFormat(
                                "Subject contains '?' mark".to_string(),
                            ));
                        }
                        Some(subject.to_string())
                    };

                    if protocol.is_some() {
                        dsn.protocol = protocol;
                    }
                    dsn.subject = subject;
                    dsn.username = username.map(percent_decode);
                    dsn.password = password.map(percent_decode);
                    dsn.addresses = addresses;
                } else {
                    let (protocol, username, password, addresses) = parse_addr(main)?;

                    if protocol.is_some() {
                        dsn.protocol = protocol;
                    }
                    dsn.username = username.map(percent_decode);
                    dsn.password = password.map(percent_decode);
                    dsn.addresses = addresses;
                }
                Ok(dsn)
            }

            fn get_question_position(main: &str) -> Option<Vec<usize>> {
                let question_pos = main
                    .bytes()
                    .enumerate()
                    .rev()
                    .filter(|(_, v)| *v == b'?')
                    .map(|(at, _v)| at)
                    .collect_vec();

                if question_pos.is_empty() {
                    None
                } else {
                    Some(question_pos)
                }
            }
            let at = if !main.starts_with('?') && ENDS_WITH_ADDR_REGEX.is_match(main) {
                let res = try_parse_url(&dsn, main, None);
                if res.is_err() {
                    get_question_position(main)
                } else {
                    None
                }
            } else {
                get_question_position(main)
            };
            // let (main, params, sep_at) = if ENDS_WITH_ADDR_REGEX.is_match(main) {
            //     (main, None, 0)
            // } else if let Some(at) = main
            //     .bytes()
            //     .enumerate()
            //     .rev()
            //     .find(|(_, v)| *v == b'?')
            //     .map(|(at, _v)| at)
            // {
            //     let (main, params) = main.split_at(at);
            //     let params = params
            //         .strip_prefix('?')
            //         .expect("split_at.1 must contain ?")
            //         .trim();
            //     if params.is_empty() {
            //         (main, None, at)
            //     } else {
            //         (main, Some(params), at)
            //     }
            // } else {
            //     (main, None, 0)
            // };

            if let Some(pos) = at {
                for (i, at) in pos.iter().enumerate() {
                    let res = try_parse_url(&dsn, main, Some(*at));
                    if res.is_ok() {
                        return res;
                    }
                    if res.is_err() && i == pos.len() - 1 {
                        return res;
                    }
                }
                Err(DsnError::InvalidFormat(input.to_string()))
            } else {
                try_parse_url(&dsn, main, None)
            }
        } else {
            // path-like dsn
            lazy_static::lazy_static! {
                static ref PATH_REGEX: Regex = Regex::new(r"(?P<path>[^?]*)\?(?P<params>.*)").unwrap();
            }
            let mut dsn = Dsn {
                driver,
                protocol,
                path: None,
                ..Default::default()
            };
            if let Some(cap) = PATH_REGEX.captures(conf) {
                let path = cap.name("path").map(|m| m.as_str().to_string());
                let params = cap.name("params").map(|m| m.as_str().to_string());
                dsn.path = path;
                dsn.params = params
                    .map(|s| {
                        s.split('&')
                            .map(|p| {
                                if let Some((k, v)) = p.split_once('=') {
                                    (percent_decode(k.to_string()), percent_decode(v.to_string()))
                                } else {
                                    (percent_decode(p.to_string()), percent_decode(String::new()))
                                }
                            })
                            .collect()
                    })
                    .unwrap_or_default();
            } else {
                dsn.path = Some(percent_decode(conf.to_string()));
            }
            Ok(dsn)
        }
    }

    #[cfg(feature = "pest")]
    pub fn from_pest(input: &str) -> Result<Self, DsnError> {
        let dsn = DsnParser::parse(Rule::dsn, input)?.next().unwrap();

        let mut to = Dsn::default();
        for pair in dsn.into_inner() {
            match pair.as_rule() {
                Rule::scheme => {
                    for inner in pair.into_inner() {
                        match inner.as_rule() {
                            Rule::driver => to.driver = inner.as_str().to_string(),
                            Rule::protocol => to.protocol = Some(inner.as_str().to_string()),
                            _ => unreachable!(),
                        }
                    }
                }
                Rule::SCHEME_IDENT => (),
                Rule::username_with_password => {
                    for inner in pair.into_inner() {
                        match inner.as_rule() {
                            Rule::username => to.username = Some(inner.as_str().to_string()),
                            Rule::password => to.password = Some(inner.as_str().to_string()),
                            _ => unreachable!(),
                        }
                    }
                }
                Rule::protocol_with_addresses => {
                    for inner in pair.into_inner() {
                        match inner.as_rule() {
                            Rule::addresses => {
                                for inner in inner.into_inner() {
                                    match inner.as_rule() {
                                        Rule::address => {
                                            let mut addr = Address::default();
                                            for inner in inner.into_inner() {
                                                match inner.as_rule() {
                                                    Rule::host => {
                                                        addr.host = Some(inner.as_str().to_string())
                                                    }
                                                    Rule::port => {
                                                        addr.port = Some(inner.as_str().parse()?)
                                                    }
                                                    Rule::path => {
                                                        addr.path = Some(
                                                            urlencoding::decode(inner.as_str())
                                                                .expect("UTF-8")
                                                                .to_string(),
                                                        )
                                                    }
                                                    _ => unreachable!(),
                                                }
                                            }
                                            to.addresses.push(addr);
                                        }
                                        _ => unreachable!(),
                                    }
                                }
                            }
                            Rule::protocol => to.protocol = Some(inner.as_str().to_string()),
                            _ => unreachable!(),
                        }
                    }
                }
                Rule::database => {
                    to.subject = Some(pair.as_str().to_string());
                }
                Rule::fragment => {
                    to.path = Some(pair.as_str().to_string());
                }
                Rule::path_like => {
                    to.path = Some(pair.as_str().to_string());
                }
                Rule::param => {
                    let (mut name, mut value) = (String::new(), String::new());
                    for inner in pair.into_inner() {
                        match inner.as_rule() {
                            Rule::name => name = inner.as_str().to_string(),
                            Rule::value => value = inner.as_str().to_string(),
                            _ => unreachable!(),
                        }
                    }
                    to.params.insert(name, value);
                }
                Rule::EOI => {}
                _ => unreachable!(),
            }
        }
        Ok(to)
    }

    #[inline]
    pub fn drain_params(&mut self) -> BTreeMap<String, String> {
        let drained = self
            .params
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        self.params.clear();
        drained
    }

    #[inline]
    pub fn set<K: Into<String>, V: Into<String>>(&mut self, key: K, value: V) -> Option<String> {
        self.params.insert(key.into(), value.into())
    }

    #[inline]
    pub fn get<T: AsRef<str>>(&self, key: T) -> Option<&String> {
        self.params.get(key.as_ref())
    }

    #[inline]
    pub fn remove<T: AsRef<str>>(&mut self, key: T) -> Option<String> {
        self.params.remove(key.as_ref())
    }

    pub(super) fn is_path_like(&self) -> bool {
        self.username.is_none()
            && self.password.is_none()
            && self.addresses.is_empty()
            && self.path.is_some()
    }

    /// Display with sensitive fields redacted.
    pub fn redacted(&self) -> RedactedDsn<'_> {
        RedactedDsn(self)
    }

    /// Display with sensitive fields redacted using caller-provided parameter policy.
    ///
    /// Passwords in the DSN authority are always redacted. The predicate only
    /// decides which query parameters should be redacted.
    pub fn redacted_with<F>(&self, is_sensitive_param: F) -> RedactedDsnWith<'_, F>
    where
        F: Fn(&str) -> bool,
    {
        RedactedDsnWith {
            dsn: self,
            is_sensitive_param,
        }
    }
}
