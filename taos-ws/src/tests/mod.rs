use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;

use futures::{SinkExt, StreamExt};
use taos_query::prelude::*;

use crate::cluster::ClusterRegistry;
use crate::query::messages::{ToMessage, WsRecv, WsRecvData, WsSend};
use crate::*;

mod authentication;
mod connection;
mod discovery;
mod handshake;
