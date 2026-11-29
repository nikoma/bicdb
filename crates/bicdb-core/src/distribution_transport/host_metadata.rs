//! Host metadata observations use the actual authenticated transport, not an
//! enrollment DTO or a recovery-role/freeze request.
use super::*;

#[derive(Debug)]
pub(crate) struct AuthenticatedHostMetadataReadReply {
    response: HostMetadataReadAcquireResponse,
    peer: MetadataReadParticipant,
    request: HostMetadataReadAcquireRequest,
    cluster_id: ClusterId,
    destination: ClusterNodeId,
    started: Instant,
    deadline: Instant,
    cancellation: CancellationToken,
}
impl AuthenticatedHostMetadataReadReply {
    pub(crate) fn into_parts(
        self,
    ) -> (
        HostMetadataReadAcquireResponse,
        MetadataReadParticipant,
        HostMetadataReadAcquireRequest,
        ClusterId,
        ClusterNodeId,
        Instant,
        Instant,
        CancellationToken,
    ) {
        (
            self.response,
            self.peer,
            self.request,
            self.cluster_id,
            self.destination,
            self.started,
            self.deadline,
            self.cancellation,
        )
    }
}

fn host_metadata_request_budget(
    started: Instant,
    requested: Duration,
    parent: &CancellationToken,
) -> Result<(CancellationToken, u64)> {
    let token = parent.child_with_deadline(started + requested);
    token.check()?;
    let remaining = token
        .deadline()
        .expect("bounded host metadata request")
        .checked_duration_since(started)
        .ok_or(BicDbError::QueryTimedOut)?;
    // The receiver subtracts its reply margin from the wire budget. Keep
    // that margin in a clipped request when the caller allowed it, while
    // the token still bounds the exchange and the returned observation.
    let wire_budget = requested.min(remaining + SERVED_REPLY_MARGIN);
    let wire_ms = u64::try_from(wire_budget.as_millis())
        .unwrap_or(5000)
        .clamp(1, 5000);
    Ok((token, wire_ms))
}

impl TcpClusterRelocationTransport {
    /// An actual authenticated exchange. Request labels remain untrusted;
    /// the receiving provider validates the real TLS participant separately.
    pub(crate) fn request_host_metadata_reply(
        &self,
        destination: &ClusterNodeId,
        request: &HostMetadataReadAcquireRequest,
        parent: &CancellationToken,
    ) -> Result<AuthenticatedHostMetadataReadReply> {
        request.validate()?;
        parent.check()?;
        let started = Instant::now();
        let token = parent.child_with_deadline(started + Duration::from_millis(request.budget_ms));
        let deadline = token.deadline().expect("bounded host metadata request");
        self.require_numeric_metadata_destination(destination, &token)?;
        let (response, peer) = self.call_with_read_participant_cancellable(
            &token,
            destination,
            ClusterDataRequest::HostMetadataReadAcquire {
                request: request.clone(),
            },
        )?;
        token.check()?;
        match response {
            ClusterDataResponse::HostMetadataReadAcquire(response) => {
                Ok(AuthenticatedHostMetadataReadReply {
                    response,
                    peer,
                    request: request.clone(),
                    cluster_id: self.cluster_id.clone(),
                    destination: destination.clone(),
                    started,
                    deadline,
                    cancellation: token,
                })
            }
            other => Err(unexpected_response("host metadata acquisition", other)),
        }
    }

    pub(crate) fn acquire_host_metadata_observation(
        &self,
        metadata_leader: &ClusterNodeId,
        business: Uuid,
        budget: Duration,
        parent: &CancellationToken,
    ) -> Result<HostMetadataReadObservation> {
        if business.is_nil() || budget.is_zero() || budget > Duration::from_secs(5) {
            return Err(transport_error(
                "host metadata acquisition needs a nonnil business and at most five seconds",
            ));
        }
        let (token, budget_ms) = host_metadata_request_budget(Instant::now(), budget, parent)?;
        let request = HostMetadataReadAcquireRequest {
            protocol_version: METADATA_READ_ACQUISITION_PROTOCOL_VERSION,
            acquisition_id: Uuid::now_v7(),
            read_request_id: business,
            requester_node_id: self.caller_node_id.clone(),
            requester_incarnation: self.caller_incarnation,
            budget_ms,
        };
        let reply = self.request_host_metadata_reply(metadata_leader, &request, &token)?;
        token.check()?;
        HostMetadataReadObservation::from_transport(reply, &request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_metadata_reply_margin_survives_nested_parent_clipping() -> Result<()> {
        let started = Instant::now() + Duration::from_secs(60);
        let deadline = started + Duration::from_millis(4500);
        let original = CancellationToken::default().child_with_deadline(deadline);
        let (pre, pre_wire_ms) =
            host_metadata_request_budget(started, Duration::from_secs(5), &original)?;
        assert_eq!(pre.deadline(), Some(deadline));
        assert_eq!(pre_wire_ms, 5000);
        assert_eq!(
            started + Duration::from_millis(pre_wire_ms) - SERVED_REPLY_MARGIN,
            deadline
        );

        let post_started = started + Duration::from_secs(1);
        let (post, post_wire_ms) =
            host_metadata_request_budget(post_started, Duration::from_secs(4), &pre)?;
        assert_eq!(post.deadline(), Some(deadline));
        let request = ClusterDataRequest::HostMetadataReadAcquire {
            request: HostMetadataReadAcquireRequest {
                protocol_version: METADATA_READ_ACQUISITION_PROTOCOL_VERSION,
                acquisition_id: Uuid::from_u128(1),
                read_request_id: Uuid::from_u128(2),
                requester_node_id: ClusterNodeId::new("n2")?,
                requester_incarnation: 1,
                budget_ms: post_wire_ms,
            },
        };
        let server_request: ClusterDataRequest =
            serde_json::from_value(serde_json::to_value(request).unwrap()).unwrap();
        let wire_budget = served_budget(&server_request, false).unwrap();
        assert_eq!(wire_budget, Duration::from_secs(4));
        assert_eq!(post_started + wire_budget - SERVED_REPLY_MARGIN, deadline);

        original.cancel();
        assert!(matches!(pre.check(), Err(BicDbError::QueryCanceled)));
        assert!(matches!(post.check(), Err(BicDbError::QueryCanceled)));
        Ok(())
    }

    #[test]
    fn host_metadata_reply_margin_respects_the_requested_budget_and_expiry() -> Result<()> {
        let started = Instant::now() + Duration::from_secs(60);
        let requested = Duration::from_millis(700);
        let unbounded = CancellationToken::default();
        let (token, wire_ms) = host_metadata_request_budget(started, requested, &unbounded)?;
        assert_eq!(token.deadline(), Some(started + requested));
        assert_eq!(wire_ms, 700);

        let deadline = started + Duration::from_millis(600);
        let short_parent = unbounded.child_with_deadline(deadline);
        let (token, wire_ms) = host_metadata_request_budget(started, requested, &short_parent)?;
        assert_eq!(token.deadline(), Some(deadline));
        assert_eq!(wire_ms, 700);

        let expired = unbounded.child_with_deadline(Instant::now());
        assert!(matches!(
            host_metadata_request_budget(Instant::now(), requested, &expired),
            Err(BicDbError::QueryTimedOut)
        ));
        Ok(())
    }
}
