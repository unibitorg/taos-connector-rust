use super::*;

impl ColumnView {
    /// Cast behaviors:
    ///
    /// - BOOL to VARCHAR/NCHAR: true => "true", false => "false"
    /// - numeric(integers/float/double) to string(varchar/nchar): like print or to_string.
    /// - string to primitive: can be parsed => primitive, others => null.
    /// - timestamp to string: RFC3339 with localized timezone.
    ///
    /// Not supported:
    /// - any to timestamp
    pub fn cast(&self, ty: Ty) -> Result<ColumnView, CastError> {
        let l_ty = self.as_ty();
        if l_ty == ty {
            return Ok(self.clone());
        }
        use Ty::*;
        match self {
            ColumnView::Bool(booleans) => {
                macro_rules! _cast_bool_to {
                    ($ty:ty) => {
                        booleans
                            .iter()
                            .map(|v| v.map(|b| if b { 1 as $ty } else { 0 as $ty }))
                            .collect_vec()
                    };
                }

                let view = match ty {
                    TinyInt => Self::from_tiny_ints(_cast_bool_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_bool_to!(i16)),
                    Int => Self::from_ints(_cast_bool_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_bool_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_bool_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_bool_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_bool_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_bool_to!(u64)),
                    Float => Self::from_floats(_cast_bool_to!(f32)),
                    Double => Self::from_doubles(_cast_bool_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "booleans can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::TinyInt(view) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        view.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => Self::from_bools(view.iter().map(|v| v.map(|b| b > 0)).collect_vec()),
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "tinyint can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::SmallInt(booleans) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        booleans.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => {
                        Self::from_bools(booleans.iter().map(|v| v.map(|b| b > 0)).collect_vec())
                    }
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "smallint can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::Int(view) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        view.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => Self::from_bools(view.iter().map(|v| v.map(|b| b > 0)).collect_vec()),
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "int can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::BigInt(booleans) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        booleans.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => {
                        Self::from_bools(booleans.iter().map(|v| v.map(|b| b > 0)).collect_vec())
                    }
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "bigint can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::UTinyInt(booleans) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        booleans.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => {
                        Self::from_bools(booleans.iter().map(|v| v.map(|b| b > 0)).collect_vec())
                    }
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "unsigned tinyint can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::USmallInt(booleans) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        booleans.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => {
                        Self::from_bools(booleans.iter().map(|v| v.map(|b| b > 0)).collect_vec())
                    }
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "unsigned smallint can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::UInt(booleans) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        booleans.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => {
                        Self::from_bools(booleans.iter().map(|v| v.map(|b| b > 0)).collect_vec())
                    }
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "unsigned int can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::UBigInt(booleans) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        booleans.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => {
                        Self::from_bools(booleans.iter().map(|v| v.map(|b| b > 0)).collect_vec())
                    }
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        booleans.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "unsigned big int can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::Float(view) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        view.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => Self::from_bools(view.iter().map(|v| v.map(|b| b > 0.0)).collect_vec()),
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "booleans can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::Double(view) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        view.iter().map(|v| v.map(|b| b as $ty)).collect_vec()
                    };
                }

                let view = match ty {
                    Bool => Self::from_bools(view.iter().map(|v| v.map(|b| b > 0.0)).collect_vec()),
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    Decimal64 => {
                        // 遍历 view，找到最大的有效位数和小数点后位数
                        let (max_precision, max_scale) =
                            view.iter().flatten().fold((0, 0), |(max_p, max_s), b| {
                                let s = b.to_string();
                                let parts: Vec<&str> = s.split('.').collect();
                                let p = parts[0].len() + parts.get(1).map_or(0, |s| s.len());
                                let s = parts.get(1).map_or(0, |s| s.len());
                                (max_p.max(p), max_s.max(s))
                            });
                        if max_precision > 18 {
                            return Err(CastError {
                                from: l_ty,
                                to: ty,
                                message: "decimal64 overflow",
                            });
                        }
                        // 将 f64 转换为 i64
                        Self::from_decimal64(
                            view.iter().map(|v| {
                                v.map(|b| {
                                    let s = b.to_string();
                                    let parts: Vec<&str> = s.split('.').collect();
                                    let scale = parts.get(1).map_or(0, |s| s.len());
                                    let mut s = s.replace(".", "");
                                    // 如果 s.len() < max_precision 将 s 后面补零
                                    if scale < max_scale {
                                        for _ in scale..max_scale {
                                            s.push('0');
                                        }
                                    }
                                    tracing::trace!(
                                        "decimal64, precision: {}, scale: {}, b: {:?}, s: {:?}",
                                        max_precision,
                                        max_scale,
                                        b,
                                        s
                                    );
                                    let b: i64 = s.parse().unwrap();
                                    b
                                })
                            }),
                            max_precision as u8,
                            max_scale as u8,
                        )
                    }
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "double cast error",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::VarChar(view) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        view.iter()
                            .map(|v| v.and_then(|b| b.as_str().parse::<$ty>().ok()))
                            .collect_vec()
                    };
                }
                let view = match ty {
                    Bool => Self::from_bools(_cast_to!(bool)),
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "booleans can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::NChar(view) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        view.iter()
                            .map(|v| v.and_then(|b| b.parse::<$ty>().ok()))
                            .collect_vec()
                    };
                }

                let view = match ty {
                    Bool => Self::from_bools(_cast_to!(bool)),
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        view.iter().map(|v| v.map(|b| b.to_string())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "can be casted to primitive types only",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::Timestamp(view) => {
                macro_rules! _cast_to {
                    ($ty:ty) => {
                        view.iter()
                            .map(|v| v.map(|b| b.as_raw_i64() as $ty))
                            .collect_vec()
                    };
                }

                let view = match ty {
                    Bool => Self::from_bools(
                        view.iter()
                            .map(|v| v.map(|b| b.as_raw_i64() > 0))
                            .collect_vec(),
                    ),
                    TinyInt => Self::from_tiny_ints(_cast_to!(i8)),
                    SmallInt => Self::from_small_ints(_cast_to!(i16)),
                    Int => Self::from_ints(_cast_to!(i32)),
                    BigInt => Self::from_big_ints(_cast_to!(i64)),
                    UTinyInt => Self::from_unsigned_tiny_ints(_cast_to!(u8)),
                    USmallInt => Self::from_unsigned_small_ints(_cast_to!(u16)),
                    UInt => Self::from_unsigned_ints(_cast_to!(u32)),
                    UBigInt => Self::from_unsigned_big_ints(_cast_to!(u64)),
                    Float => Self::from_floats(_cast_to!(f32)),
                    Double => Self::from_doubles(_cast_to!(f64)),
                    VarChar => Self::from_varchar::<String, _, _, _>(
                        view.iter()
                            .map(|v| v.map(|b| b.to_datetime_with_tz().to_rfc3339())),
                    ),
                    NChar => Self::from_nchar::<String, _, _, _>(
                        view.iter()
                            .map(|v| v.map(|b| b.to_datetime_with_tz().to_rfc3339())),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "Timestamp cast error",
                        })
                    }
                };
                Ok(view)
            }
            ColumnView::Decimal64(view) => {
                let view = match ty {
                    Double => Self::from_doubles(
                        view.iter()
                            .map(|v| v.and_then(|b| b.as_bigdecimal().to_f64()))
                            .collect_vec(),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "decimal64 can be casted to double only",
                        });
                    }
                };
                Ok(view)
            }
            ColumnView::Decimal(view) => {
                let view = match ty {
                    Double => Self::from_doubles(
                        view.iter()
                            .map(|v| v.and_then(|b| b.as_bigdecimal().to_f64()))
                            .collect_vec(),
                    ),
                    _ => {
                        return Err(CastError {
                            from: l_ty,
                            to: ty,
                            message: "decimal can be casted to double only",
                        });
                    }
                };
                Ok(view)
            }
            _ => todo!(),
        }
    }

    pub fn cast_origin_type(&self, ty: Ty, origin_ty: &str) -> Result<ColumnView, CastError> {
        let l_ty = self.as_ty();
        if l_ty == ty {
            return Ok(self.clone());
        }
        match (self, ty) {
            (ColumnView::Double(d_view), Ty::Decimal64) => {
                // origin_ty 的格式 DECIMAL(precision, scale)， 从中解析出 precision 和 scale
                let start = origin_ty.find('(').ok_or(CastError {
                    from: Ty::Double,
                    to: Ty::Decimal64,
                    message: "invalid decimal64 type",
                })?;
                let end = origin_ty.find(')').ok_or(CastError {
                    from: Ty::Double,
                    to: Ty::Decimal64,
                    message: "invalid decimal64 type",
                })?;
                let params = origin_ty.slice(start + 1..end);
                let mut parts = params.split(',').map(|x| x.trim());
                let precision = parts
                    .next()
                    .and_then(|p| p.parse::<u8>().ok())
                    .expect("precision must be specified in origin_ty");
                let scale = parts
                    .next()
                    .and_then(|s| s.parse::<u8>().ok())
                    .expect("scale must be specified in origin_ty");

                Ok(Self::from_decimal64(
                    d_view.iter().map(|v| {
                        v.map(|b| {
                            let s = b.to_string();
                            let parts: Vec<&str> = s.split('.').collect();
                            let scale_cur = parts.get(1).map_or(0, |s| s.len().as_u8());
                            let mut s = s.replace(".", "");
                            // 如果 scale_cur < scale 将 s 后面补零
                            if scale_cur < scale {
                                for _ in scale_cur..scale {
                                    s.push('0');
                                }
                            }
                            let b: i64 = s.parse().unwrap();
                            b
                        })
                    }),
                    precision,
                    scale,
                ))
            }
            (ColumnView::Double(d_view), Ty::Decimal) => {
                // origin_ty 的格式 DECIMAL(precision, scale)， 从中解析出 precision 和 scale
                let start = origin_ty.find('(').ok_or(CastError {
                    from: Ty::Double,
                    to: Ty::Decimal,
                    message: "invalid decimal type",
                })?;
                let end = origin_ty.find(')').ok_or(CastError {
                    from: Ty::Double,
                    to: Ty::Decimal,
                    message: "invalid decimal type",
                })?;
                let params = origin_ty.slice(start + 1..end);
                let mut parts = params.split(',').map(|x| x.trim());
                let precision = parts
                    .next()
                    .and_then(|p| p.parse::<u8>().ok())
                    .expect("precision must be specified in origin_ty");
                let scale = parts
                    .next()
                    .and_then(|s| s.parse::<u8>().ok())
                    .expect("scale must be specified in origin_ty");

                Ok(Self::from_decimal(
                    d_view.iter().map(|v| {
                        v.map(|b| {
                            let s = b.to_string();
                            let parts: Vec<&str> = s.split('.').collect();
                            let scale_cur = parts.get(1).map_or(0, |s| s.len().as_u8());
                            let mut s = s.replace(".", "");
                            // 如果 scale_cur < scale 将 s 后面补零
                            if scale_cur < scale {
                                for _ in scale_cur..scale {
                                    s.push('0');
                                }
                            }
                            let b: i128 = s.parse().unwrap();
                            tracing::info!("b: {b}, precision: {precision}, scale: {scale}");
                            b
                        })
                    }),
                    precision,
                    scale,
                ))
            }
            _ => todo!(),
        }
    }

    pub fn cast_with_schema(&self, schema: &DataType) -> Result<ColumnView, CastError> {
        let ty = schema.ty();
        if !ty.is_decimal() {
            self.cast(ty)
        } else {
            let prec_scale = schema.as_prec_scale_unchecked();
            macro_rules! to_decimal {
                ($iter:expr) => {{
                    let iter = { $iter };
                    match ty {
                        Ty::Decimal => Ok(ColumnView::Decimal(
                            DecimalView::<i128>::from_bigdecimal_with(iter, prec_scale),
                        )),
                        Ty::Decimal64 => Ok(ColumnView::Decimal64(
                            DecimalView::<i64>::from_bigdecimal_with(iter, prec_scale),
                        )),
                        _ => unreachable!(),
                    }
                }};
            }
            match self {
                ColumnView::Bool(view) => {
                    to_decimal!(view
                        .iter()
                        .map(|v| v.and_then(|v| BigDecimal::from_i8(v as i8))))
                }
                ColumnView::TinyInt(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_i8)))
                }
                ColumnView::SmallInt(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_i16)))
                }
                ColumnView::Int(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_i32)))
                }
                ColumnView::BigInt(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_i64)))
                }
                ColumnView::Float(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_f32)))
                }
                ColumnView::Double(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_f64)))
                }
                ColumnView::Timestamp(view) => {
                    to_decimal!(view.iter().map(|v| {
                        v.and_then(|v| {
                            let ts = v.as_raw_i64();
                            BigDecimal::from_i64(ts)
                        })
                    }))
                }
                ColumnView::UTinyInt(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_u8)))
                }
                ColumnView::USmallInt(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_u16)))
                }
                ColumnView::UInt(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_u32)))
                }
                ColumnView::UBigInt(view) => {
                    to_decimal!(view.iter().map(|v| v.and_then(BigDecimal::from_u64)))
                }
                ColumnView::VarChar(view) => {
                    to_decimal!(view
                        .iter()
                        .map(|v| { v.and_then(|s| { BigDecimal::from_str(s.as_str()).ok() }) }))
                }
                ColumnView::NChar(view) => {
                    to_decimal!(view
                        .iter()
                        .map(|v| { v.and_then(|s| { BigDecimal::from_str(s).ok() }) }))
                }
                ColumnView::Decimal(view) => {
                    to_decimal!(view.iter().map(|v| v.map(|d| { d.as_bigdecimal() })))
                }
                ColumnView::Decimal64(view) => {
                    to_decimal!(view.iter().map(|v| v.map(|d| { d.as_bigdecimal() })))
                }
                ColumnView::Json(_) => Err(CastError {
                    from: self.as_ty(),
                    to: ty,
                    message: "json can not be casted to decimal type",
                }),
                ColumnView::VarBinary(_) => Err(CastError {
                    from: self.as_ty(),
                    to: ty,
                    message: "varbinary can not be casted to decimal type",
                }),
                ColumnView::Geometry(_) => Err(CastError {
                    from: self.as_ty(),
                    to: ty,
                    message: "geometry can not be casted to decimal type",
                }),
                ColumnView::Blob(_) => Err(CastError {
                    from: self.as_ty(),
                    to: ty,
                    message: "blob can not be casted to decimal type",
                }),
            }
        }
    }

    pub fn cast_precision(&self, precision: Precision) -> ColumnView {
        match self {
            ColumnView::Timestamp(view) => ColumnView::Timestamp(view.cast_precision(precision)),
            _ => self.clone(),
        }
    }

    pub unsafe fn as_timestamp_view(&self) -> &TimestampView {
        match self {
            ColumnView::Timestamp(view) => view,
            _ => unreachable!(),
        }
    }
}
