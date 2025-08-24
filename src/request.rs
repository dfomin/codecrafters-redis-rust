use anyhow::{Error, Result};

pub enum Request<'a> {
    Ping,
    Echo(&'a str),
    Set(&'a str, &'a str),
    Get(&'a str),
}

impl<'a> Request<'a> {
    pub fn parse(data: &'a [u8]) -> Result<Request<'a>> {
        let mut index = 0;
        while index < data.len() {
            if data[index] == b'*' {
                let (array, new_index) = parse_array(data, index + 1)?;
                index = new_index;
                if array.len() == 1 && array[0].to_lowercase() == "ping" && index == data.len() {
                    return Ok(Request::Ping);
                } else if array.len() == 2
                    && array[0].to_lowercase() == "echo"
                    && index == data.len()
                {
                    return Ok(Request::Echo(array[1]));
                } else if array.len() == 3 && array[0].to_lowercase() == "set" {
                    return Ok(Request::Set(array[1], array[2]));
                } else if array.len() == 2 && array[0].to_lowercase() == "get" {
                    return Ok(Request::Get(array[1]));
                } else {
                    let payload = std::str::from_utf8(&data)?;
                    return Err(Error::msg(format!("Unexpected input '{}'", payload)));
                }
            } else {
                let payload = std::str::from_utf8(&data)?;
                return Err(Error::msg(format!("Unexpected input '{}'", payload)));
            }
        }
        let payload = std::str::from_utf8(&data)?;
        Err(Error::msg(format!("Unexpected input '{}'", payload)))
    }
}

fn parse_simple_string<'a>(data: &'a [u8], mut index: usize) -> Result<(&'a str, usize)> {
    let start = index;
    while index < data.len() {
        if data[index] == b'\r' && index + 1 < data.len() && data[index + 1] == b'\n' {
            let simple_string = std::str::from_utf8(&data[start..index])?;
            return Ok((simple_string, index + 2));
        }

        index += 1;
    }
    Err(Error::msg("Incorrect simple string"))
}

fn parse_bulk_string<'a>(data: &'a [u8], index: usize) -> Result<(&'a str, usize)> {
    let (count, index) = parse_integer(data, index)?;
    if count < 0 {
        return Err(Error::msg(format!("Unexpected string size '{}'", count)));
    }
    let count = count as usize;
    if index + count + 1 >= data.len() {
        return Err(Error::msg(
            "Unexpected string end while parsing bulk string",
        ));
    }
    if data[index + count] != b'\r' || data[index + count + 1] != b'\n' {
        return Err(Error::msg("Bulk string should end with \\r\\n"));
    }
    let bulk_string = std::str::from_utf8(&data[index..index + count])?;
    Ok((bulk_string, index + count + 2))
}

fn parse_integer<'a>(data: &'a [u8], mut index: usize) -> Result<(i32, usize)> {
    let mut result = 0;
    let is_negative = data[index] == b'-';
    if data[index] == b'-' || data[index] == b'+' {
        index += 1;
    }
    while index < data.len() {
        if data[index] == b'\r' && index + 1 < data.len() && data[index + 1] == b'\n' {
            if is_negative {
                result = -result;
            }
            return Ok((result, index + 2));
        }

        if !data[index].is_ascii_digit() {
            return Err(Error::msg(format!(
                "Unexpected character '{}' in integer",
                data[index] as char
            )));
        }

        let digit = data[index] - b'0';
        result *= 10;
        result += digit as i32;

        index += 1;
    }

    Err(Error::msg("Incorrect integer"))
}

fn parse_array<'a>(data: &'a [u8], index: usize) -> Result<(Vec<&'a str>, usize)> {
    let (count, mut index) = parse_integer(data, index)?;
    if count < 0 {
        return Err(Error::msg(format!("Unexpected string size '{}'", count)));
    }
    let count = count as usize;
    let mut array: Vec<&'a str> = vec![];
    for _ in 0..count {
        let (bulk_string, new_index) = parse_bulk_string(data, index + 1)?;
        index = new_index;
        array.push(bulk_string);
    }
    Ok((array, index))
}
