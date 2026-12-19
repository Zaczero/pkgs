use super::*;

pub(in crate::native::capture::native_capture_fixture) fn encode(
    encoder: &mut Encoder,
    settlement: &ChildSettlement,
) -> Result<(), String> {
    match settlement {
        ChildSettlement::Absent => encoder.byte(0),
        ChildSettlement::Unavailable(error) => {
            encoder.byte(1);
            encoder.string(error)?;
        },
        ChildSettlement::Unsettled(availability) => {
            encoder.byte(2);
            encoder.byte(availability.code());
        },
        ChildSettlement::RunnerConsumed(wait) => {
            validate_wait(*wait)?;
            encoder.byte(3);
            match wait {
                ConsumedWait::DirectChild { pid, status } => {
                    encoder.byte(0);
                    encoder.u32(*pid);
                    encoder.i32(status.into_raw());
                },
                ConsumedWait::GroupExit(exit) => {
                    encoder.byte(1);
                    encode_group(encoder, *exit);
                },
            }
        },
        ChildSettlement::GuardianConsumed(exit) => {
            if !exit.valid() {
                return Err("invalid guardian consuming status".to_owned());
            }
            encoder.byte(4);
            encode_group(encoder, *exit);
        },
        ChildSettlement::Failed(error) => {
            encoder.byte(5);
            encoder.string(error)?;
        },
    }
    Ok(())
}

fn encode_group(encoder: &mut Encoder, exit: GroupExit) {
    encoder.u32(exit.pid);
    encoder.i32(exit.code);
    encoder.i32(exit.status);
}

fn decode_group(decoder: &mut Decoder<'_>) -> Result<GroupExit, String> {
    let exit = GroupExit {
        pid: decoder.u32()?,
        code: decoder.i32()?,
        status: decoder.i32()?,
    };
    if !exit.valid() {
        return Err("invalid settlement group consuming status".to_owned());
    }
    Ok(exit)
}

pub(in crate::native::capture::native_capture_fixture) fn decode(
    decoder: &mut Decoder<'_>,
) -> Result<ChildSettlement, String> {
    match decoder.byte()? {
        0 => Ok(ChildSettlement::Absent),
        1 => decoder.string().map(ChildSettlement::Unavailable),
        2 => Availability::from_code(decoder.byte()?).map(ChildSettlement::Unsettled),
        3 => {
            let wait = match decoder.byte()? {
                0 => ConsumedWait::DirectChild {
                    pid: decoder.u32()?,
                    status: ExitStatus::from_raw(decoder.i32()?),
                },
                1 => ConsumedWait::GroupExit(decode_group(decoder)?),
                _ => return Err("invalid runner consuming mechanism tag".to_owned()),
            };
            validate_wait(wait)?;
            Ok(ChildSettlement::RunnerConsumed(wait))
        },
        4 => decode_group(decoder).map(ChildSettlement::GuardianConsumed),
        5 => decoder.string().map(ChildSettlement::Failed),
        _ => Err("invalid child settlement tag".to_owned()),
    }
}
