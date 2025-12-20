pub fn encode_geo(long: f64, lat: f64) -> u64 {
    let long = (2f64.powi(26) * (long + 180.0) / (360.0)) as u64;
    let lat = (2f64.powi(26) * (lat + 85.05112878) / (85.05112878 * 2.0)) as u64;
    let mut long_interleave = 0u64;
    let mut lat_interleave = 0u64;
    for i in 0..32 {
        long_interleave |= ((long & (1 << i)) >> i) << (2 * i);
        lat_interleave |= ((lat & (1 << i)) >> i) << (2 * i);
    }
    long_interleave <<= 1;
    long_interleave | lat_interleave
}

pub fn decode_geo(score: u64) -> (f64, f64) {
    let long_interleave = (score >> 1) & 0x5555555555555555;
    let lat_interleave = score & 0x5555555555555555;
    let mut long = 0;
    let mut lat = 0;
    for i in 0..32 {
        long |= ((1 << (2 * i)) & long_interleave) >> (2 * i);
        lat |= ((1 << (2 * i)) & lat_interleave) >> (2 * i);
    }
    (
        (((long as f64) / 2f64.powi(26)) * 360.0) - 180.0,
        (((lat as f64) / 2f64.powi(26)) * (85.05112878 * 2.0)) - 85.05112878,
    )
}
