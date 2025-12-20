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
