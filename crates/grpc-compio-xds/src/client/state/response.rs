use super::*;

impl AdsState {
    /// A response arrived on the stream of `generation`.
    pub(crate) fn on_response(&mut self, generation: u64, resp: DiscoveryResponse, now: Instant) {
        let Some(server) = self.server_of(generation) else {
            return;
        };
        // A response proves the stream reached the server.
        self.mark_connected(server, now);
        if let StreamState::Open { got_response, .. } = &mut self.servers[server].stream {
            *got_response = true;
        } // coverage: unreachable (responses come only on an open stream)
        self.servers[server].backoff_next = self.config.backoff.initial;
        self.servers[server].last_error = None;
        self.set_healthy(server, true);

        // A higher-priority server is back: use it, and close the lower ones.
        if server < self.active {
            for i in server + 1..self.servers.len() {
                if !matches!(self.servers[i].stream, StreamState::Idle) {
                    self.servers[i].stream = StreamState::Idle;
                    self.servers[i].versions.clear();
                    self.actions.push(Action::CloseStream { server: i });
                }
            }
            self.active = server;
            self.start_timers(now);
        }

        let Some(ty) = ResourceType::from_type_url(&resp.type_url) else {
            // A type we never asked for: NACK it as is.
            self.actions.push(Action::Send {
                server,
                request: Box::new(DiscoveryRequest {
                    type_url: resp.type_url.clone(),
                    response_nonce: resp.nonce,
                    error_detail: Some(nack_status(&format!(
                        "unsupported resource type {:?}",
                        resp.type_url
                    ))),
                    ..Default::default()
                }),
            });
            return;
        };

        let policy = self.policy(server);
        let state = self.types.entry(ty).or_default();
        let (_, nonce) = self.servers[server].versions.entry(ty).or_default();
        *nonce = resp.nonce.clone();

        let mut errors = Vec::new();
        let mut seen = std::collections::HashSet::new();
        // `grpc.xds.update`: under compio-sim a fault rule can reject every
        // resource of the update, which NACKs it.
        #[cfg(compio_sim)]
        let injected = match grpc_compio::rt::sim::fault::hit(
            grpc_compio::rt::sim::fault::Site::XdsUpdate,
            None,
        ) {
            Some(grpc_compio::rt::sim::fault::Fault::Status(status)) => {
                Some(status.message().to_owned())
            }
            _ => None,
        };
        let (mut valid, mut invalid) = (0, 0);
        for (i, any) in resp.resources.iter().enumerate() {
            let (name, result) = match ty.decode(any, &self.servers[server].decode) {
                Ok(r) => r,
                Err(e) => {
                    invalid += 1;
                    errors.push(format!("resource {i}: {e}"));
                    continue;
                }
            };
            #[cfg(compio_sim)]
            let result = match &injected {
                Some(message) => Err(crate::resource::ValidationError::new(message.clone())),
                None => result,
            };
            if !seen.insert(name.clone()) {
                invalid += 1;
                errors.push(format!("resource {name:?} appears twice"));
                continue;
            }
            if result.is_ok() {
                valid += 1;
            } else {
                invalid += 1;
            }
            let Some(entry) = state.resources.get_mut(&name) else {
                // Not subscribed: ignored.
                continue;
            };
            match result {
                Ok(res) => {
                    entry.dne_deadline = None;
                    // A valid version clears an error; watchers that heard
                    // one hear the resource again even if it is unchanged.
                    let had_error = entry.error.take().is_some();
                    entry.version = resp.version_info.clone();
                    let unchanged = entry
                        .cached
                        .as_ref()
                        .is_some_and(|(_, bytes)| *bytes == any.value);
                    if !unchanged || had_error {
                        entry.cached = Some((res.clone(), any.value.clone()));
                        entry.notify(&Event::Resource(res), &mut self.actions);
                    }
                }
                Err(e) => {
                    let msg = format!("{ty} resource {name:?}: {e}");
                    // The server did answer, so no timer runs for it.
                    entry.data_error(
                        ErrorState::Nacked,
                        XdsError::new(Code::InvalidArgument, msg.as_str()),
                        resp.version_info.clone(),
                        policy.drop_on_data_error,
                        &mut self.actions,
                    );
                    errors.push(msg);
                }
            }
        }
        // Errors the server reports for resources it can't send (xRFC TP3).
        // As in C++: a malformed one is NACKed; one for a subscribed
        // resource counts as an invalid resource and as seen (so it is not
        // also deleted).
        let resource_errors = if policy.resource_errors {
            &resp.resource_errors[..]
        } else {
            &[]
        };
        for (i, resource_error) in resource_errors.iter().enumerate() {
            let name = resource_error
                .resource_name
                .as_ref()
                .map_or("", |n| n.name.as_str());
            let status = resource_error
                .error_detail
                .as_ref()
                .filter(|s| s.code != Code::Ok as i32);
            if name.is_empty() {
                invalid += 1;
                errors.push(format!("resource_errors {i}: resource_name unset"));
                continue;
            }
            let Some(status) = status else {
                invalid += 1;
                errors.push(format!(
                    "resource_errors {i}: {name}: error_detail must be non-OK"
                ));
                continue;
            };
            let Some(entry) = state.resources.get_mut(name) else {
                continue;
            };
            invalid += 1;
            seen.insert(name.to_owned());
            let (code, detail) = (Code::from_i32(status.code), status.message.as_str());
            let data_error = matches!(code, Code::NotFound | Code::PermissionDenied);
            entry.data_error(
                ErrorState::ReceivedError,
                XdsError::new(
                    code,
                    format!("{ty} resource {name:?}: the xDS server reported {code}: {detail}"),
                ),
                resp.version_info.clone(),
                data_error && policy.drop_on_data_error,
                &mut self.actions,
            );
        }
        if valid + invalid > 0 {
            self.actions.push(Action::ResourceUpdates {
                server,
                ty,
                valid,
                invalid,
            });
        }

        // A listener or cluster missing from a response was deleted: a data
        // error, said once (gRFC A88).
        if ty.is_all_resources_required_in_sotw() {
            for (name, entry) in state.resources.iter_mut() {
                if seen.contains(name)
                    || entry.cached.is_none()
                    || entry
                        .error
                        .as_ref()
                        .is_some_and(|e| e.state == ErrorState::DoesNotExist)
                {
                    continue;
                }
                entry.data_error(
                    ErrorState::DoesNotExist,
                    XdsError::new(
                        Code::NotFound,
                        format!("{ty} resource {name:?} was deleted by the xDS server"),
                    ),
                    resp.version_info.clone(),
                    policy.drop_on_deletion,
                    &mut self.actions,
                );
            }
        }

        let (version, nonce) = self.servers[server].versions.entry(ty).or_default();
        let error_detail = if errors.is_empty() {
            *version = resp.version_info;
            None
        } else {
            Some(nack_status(&errors.join("; ")))
        };
        let names = state.resources.keys().cloned().collect();
        let (version, nonce) = (version.clone(), nonce.clone());
        self.push_request(server, ty, names, version, nonce, error_detail);
    }
}

pub(super) fn nack_status(message: &str) -> RpcStatus {
    RpcStatus {
        code: grpc_compio::Code::InvalidArgument as i32,
        message: message.to_owned(),
        details: Vec::new(),
    }
}
