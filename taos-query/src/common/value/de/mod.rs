//! Value de-serialization.
//!
//! All values queried from TDengine sql could be deserialized to a Rust type.
//! Commonly, you can deserialize a value directly into a [crate::common::Value].
//!
use serde::de::value::Error;
use serde::de::{self, IntoDeserializer};

const TIMESTAMP_VARIANTS: [&str; 3] = ["Milliseconds", "Microseconds", "Nanoseconds"];
const VALUE_VARIANTS: [&str; 21] = [
    "Null",
    "Bool",
    "TinyInt",
    "SmallInt",
    "Int",
    "BigInt",
    "Float",
    "Double",
    "VarChar",
    "Timestamp",
    "NChar",
    "UTinyInt",
    "USmallInt",
    "UInt",
    "UBigInt",
    "Json",
    "VarBinary",
    "Decimal",
    "Blob",
    "MediumBlob",
    "Geometry",
];

pub struct UnitOnly;

impl<'de> de::VariantAccess<'de> for UnitOnly {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Self::Error> {
        Ok(())
    }

    fn newtype_variant_seed<T>(self, _seed: T) -> Result<T::Value, Self::Error>
    where
        T: de::DeserializeSeed<'de>,
    {
        Err(de::Error::invalid_type(
            de::Unexpected::UnitVariant,
            &"newtype variant",
        ))
    }

    fn tuple_variant<V>(self, _len: usize, _visitor: V) -> Result<V::Value, Self::Error>
    where
        V: de::Visitor<'de>,
    {
        Err(de::Error::invalid_type(
            de::Unexpected::UnitVariant,
            &"tuple variant",
        ))
    }

    fn struct_variant<V>(
        self,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: de::Visitor<'de>,
    {
        Err(de::Error::invalid_type(
            de::Unexpected::UnitVariant,
            &"struct variant",
        ))
    }
}

struct EnumValueDeserializer<D> {
    variant: &'static str,
    value: D,
}

impl<'de, D> de::EnumAccess<'de> for EnumValueDeserializer<D>
where
    D: de::Deserializer<'de, Error = Error>,
{
    type Error = Error;
    type Variant = Self;

    fn variant_seed<V>(self, seed: V) -> Result<(V::Value, Self::Variant), Self::Error>
    where
        V: de::DeserializeSeed<'de>,
    {
        let variant = seed.deserialize(self.variant.into_deserializer())?;
        Ok((variant, self))
    }
}

impl<'de, D> de::VariantAccess<'de> for EnumValueDeserializer<D>
where
    D: de::Deserializer<'de, Error = Error>,
{
    type Error = Error;

    fn unit_variant(self) -> Result<(), Self::Error> {
        Ok(())
    }

    fn newtype_variant_seed<T>(self, seed: T) -> Result<T::Value, Self::Error>
    where
        T: de::DeserializeSeed<'de>,
    {
        seed.deserialize(self.value)
    }

    fn tuple_variant<V>(self, _len: usize, _visitor: V) -> Result<V::Value, Self::Error>
    where
        V: de::Visitor<'de>,
    {
        Err(de::Error::custom("expected a newtype variant, not a tuple"))
    }

    fn struct_variant<V>(
        self,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: de::Visitor<'de>,
    {
        Err(de::Error::custom(
            "expected a newtype variant, not a struct",
        ))
    }
}

mod borrowed;
mod ref_value;

mod value;

#[cfg(test)]
mod tests {
    use crate::common::{BorrowedValue, Timestamp, Value};
    use serde::Deserialize;

    #[test]
    fn timestamp_variants_preserve_precision_for_all_ownership_modes() {
        for timestamp in [
            Timestamp::Milliseconds(-123),
            Timestamp::Microseconds(456),
            Timestamp::Nanoseconds(789),
        ] {
            let value = Value::Timestamp(timestamp);
            assert_eq!(Timestamp::deserialize(value.clone()).unwrap(), timestamp);
            assert_eq!(Timestamp::deserialize(&value).unwrap(), timestamp);
            assert_eq!(
                Timestamp::deserialize(BorrowedValue::Timestamp(timestamp)).unwrap(),
                timestamp
            );
            assert_eq!(Value::deserialize(value.clone()).unwrap(), value);
            assert_eq!(Value::deserialize(&value).unwrap(), value);
            assert_eq!(
                Value::deserialize(BorrowedValue::Timestamp(timestamp)).unwrap(),
                value
            );
        }
    }

    #[test]
    fn timestamp_deserialization_rejects_non_timestamp_values() {
        let value = Value::Int(42);
        assert!(Timestamp::deserialize(value.clone()).is_err());
        assert!(Timestamp::deserialize(&value).is_err());
        assert!(Timestamp::deserialize(BorrowedValue::Int(42)).is_err());
    }
}
