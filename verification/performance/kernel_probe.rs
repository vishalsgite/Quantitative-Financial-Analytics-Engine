use std::{env, fs, hint::black_box, time::Instant};

struct Case {
    x: f64,
    k: f64,
    center: f64,
    width: f64,
    sign: f64,
    expiry: bool,
}

// Both native probes call the host C math library for this scalar experiment.
unsafe extern "C" {
    fn erfc(x: f64) -> f64;
}

fn cdf(x: f64) -> f64 {
    // erfc takes and returns one double, with no pointer or ownership crossing the ABI.
    unsafe { erfc(-x / std::f64::consts::SQRT_2) / 2.0 }
}

fn price(c: &Case) -> f64 {
    if c.width == 0.0 {
        return (c.sign * (c.x - c.k)).max(0.0);
    }
    let d1 = c.center + c.width / 2.0;
    let d2 = c.center - c.width / 2.0;
    (c.sign * (c.x * cdf(c.sign * d1) - c.k * cdf(c.sign * d2))).max(0.0)
}

#[unsafe(no_mangle)]
pub extern "C" fn prepared_price(x: f64, k: f64, center: f64, width: f64, sign: f64) -> f64 {
    price(&Case { x, k, center, width, sign, expiry: false })
}

fn run(cases: &[Case], group: usize, offset: usize) -> f64 {
    let mut sum = 0.0;
    let mut index = offset % cases.len();
    for _ in 0..group {
        sum += price(&cases[index]);
        index += 1;
        if index == cases.len() {
            index = 0;
        }
    }
    sum
}

fn parse(line: &str) -> Case {
    let fields: Vec<f64> = line.split(',').map(|part| part.parse().unwrap()).collect();
    let [model, sign, x, k, t, r, q, vol] = fields[..] else {
        panic!("expected eight fixture fields");
    };
    let forward = model == 76.0;
    let width = vol * t.sqrt();
    let carry = if forward { 0.0 } else { r - q };
    Case {
        x: x * (-(if forward { r } else { q }) * t).exp(),
        k: k * (-r * t).exp(),
        center: if width == 0.0 { 0.0 } else { (((x - k) / k).ln_1p() + carry * t) / width },
        width,
        sign,
        expiry: t == 0.0,
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let data = fs::read_to_string(&args[1]).unwrap();
    let cases: Vec<_> = data.lines().map(parse).collect();
    assert!(!cases.is_empty());
    if args[2] == "values" {
        for c in &cases {
            let status = if c.expiry { "EXPIRY_PAYOFF" }
                         else if c.width == 0.0 { "ZERO_VOLATILITY" }
                         else { "INTERIOR" };
            println!("{:.17},{status}", price(c));
        }
        return;
    }
    let group = args[2].parse().unwrap();
    for i in 0..12000 {
        black_box(run(&cases, group, i));
    }
    let mut samples = [0; 8000];
    let mut sum = 0.0;
    for (i, sample) in samples.iter_mut().enumerate() {
        let start = Instant::now();
        sum += black_box(run(&cases, group, i));
        *sample = start.elapsed().as_nanos();
    }
    let elapsed = samples.iter().sum::<u128>() as f64;
    samples.sort_unstable();
    println!("rust group={group} prices_per_s={:.0} group_ns={}/{}/{}/{} checksum={sum:.6}",
             samples.len() as f64 * group as f64 * 1e9 / elapsed,
             samples[3999], samples[7599], samples[7919], samples[7991]);
}
