//! Bound the portable Roaring record before handing it to the standard library.
use super::ErrorKind;

pub(super) fn read(
    bytes: &[u8],
    max_members: usize,
    allocation_budget: usize,
) -> std::result::Result<(crate::roaring::RoaringBitmap, usize, usize), ErrorKind> {
    let u16_at = |i: usize| -> std::result::Result<usize, ErrorKind> {
        Ok(u16::from_le_bytes(
            bytes
                .get(i..i + 2)
                .ok_or(ErrorKind::Truncated)?
                .try_into()
                .unwrap(),
        ) as usize)
    };
    let u32_at = |i: usize| -> std::result::Result<usize, ErrorKind> {
        Ok(u32::from_le_bytes(
            bytes
                .get(i..i + 4)
                .ok_or(ErrorKind::Truncated)?
                .try_into()
                .unwrap(),
        ) as usize)
    };
    let cookie = u32_at(0)?;
    let runs = cookie & 0xffff == 12347;
    if !runs && cookie != 12346 {
        return Err(ErrorKind::InvalidValue);
    }
    let count = if runs { (cookie >> 16) + 1 } else { u32_at(4)? };
    if count > 65536 {
        return Err(ErrorKind::InvalidLength);
    }
    let flags = if runs { 4 } else { 8 };
    let keys = flags + if runs { count.div_ceil(8) } else { 0 };
    let has_offsets = !runs || count >= 4;
    let offsets = keys + count * 4;
    let mut position = offsets + if has_offsets { count * 4 } else { 0 };
    if position > bytes.len() {
        return Err(ErrorKind::Truncated);
    }
    let descriptions = bytes[keys..offsets].as_chunks::<4>().0;
    for (i, description) in descriptions.iter().enumerate() {
        let cardinal = u16::from_le_bytes([description[2], description[3]]) as usize + 1;
        // The checked library reader validates key ordering and container data.
        // Offsets are ignored by that reader, so validate them here.
        if has_offsets && u32_at(offsets + i * 4)? != position {
            return Err(ErrorKind::InvalidValue);
        }
        let run = runs && bytes[flags + i / 8] & (1 << (i % 8)) != 0;
        position += if run {
            2 + u16_at(position)? * 4
        } else if cardinal <= 4096 {
            cardinal * 2
        } else {
            8192
        };
        if position > bytes.len() {
            return Err(ErrorKind::Truncated);
        }
    }
    // Account for the container table and temporary storage before it
    // allocates anything from the wire's lengths.
    let allocation = position * 2 + count * 128;
    if allocation > allocation_budget {
        return Err(ErrorKind::LimitExceeded);
    }
    // Parse members tolerantly, as the Java reader does: normalize
    // duplicate/unsorted array members, overlapping or zero runs, and
    // header cardinalities that disagree with contents into canonical
    // stores, instead of rejecting what Java accepts (see bits.rs
    // `decode_bitmap`). The structural walk above already bounds every
    // read; this pass only materializes membership.
    let mut bitmap = crate::roaring::RoaringBitmap::new();
    let mut data = offsets + if has_offsets { count * 4 } else { 0 };
    for (i, description) in descriptions.iter().enumerate() {
        let key = u16::from_le_bytes([description[0], description[1]]) as u32;
        let cardinal = u16::from_le_bytes([description[2], description[3]]) as usize + 1;
        let base = key << 16;
        let run = runs && bytes[flags + i / 8] & (1 << (i % 8)) != 0;
        if run {
            let run_count = u16_at(data)?;
            data += 2;
            for _ in 0..run_count {
                let start = u16_at(data)? as u32;
                let length = u16_at(data + 2)? as u32;
                data += 4;
                let lo = base + start;
                let hi = (base + start + length).min(base | 0xFFFF);
                if lo <= hi {
                    bitmap.insert_range(lo..=hi);
                }
            }
        } else if cardinal <= 4096 {
            for j in 0..cardinal {
                bitmap.insert(base + u16_at(data + j * 2)? as u32);
            }
            data += cardinal * 2;
        } else {
            for (word_index, chunk) in bytes[data..data + 8192].chunks_exact(8).enumerate() {
                let mut word = u64::from_le_bytes(chunk.try_into().unwrap());
                while word != 0 {
                    bitmap.insert(base + (word_index as u32) * 64 + word.trailing_zeros());
                    word &= word - 1;
                }
            }
            data += 8192;
        }
    }
    if data != position || bitmap.len() as usize > max_members {
        return Err(ErrorKind::InvalidValue);
    }
    Ok((bitmap, position, allocation))
}
