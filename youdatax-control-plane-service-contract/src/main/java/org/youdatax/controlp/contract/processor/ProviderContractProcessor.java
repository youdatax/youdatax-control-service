package org.youdatax.controlp.contract.processor;

import static java.lang.String.format;

import java.time.Clock;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import org.eclipse.edc.connector.controlplane.contract.spi.negotiation.observe.ContractNegotiationObservable;
import org.eclipse.edc.connector.controlplane.contract.spi.negotiation.store.ContractNegotiationStore;
import org.eclipse.edc.connector.controlplane.contract.spi.types.agreement.ContractAgreement;
import org.eclipse.edc.connector.controlplane.contract.spi.types.agreement.ContractAgreementMessage;
import org.eclipse.edc.connector.controlplane.contract.spi.types.agreement.ContractNegotiationEventMessage;
import org.eclipse.edc.connector.controlplane.contract.spi.types.negotiation.ContractNegotiation;
import org.eclipse.edc.connector.controlplane.contract.spi.types.negotiation.ContractOfferMessage;
import org.eclipse.edc.connector.controlplane.contract.spi.types.protocol.ContractNegotiationAck;
import org.eclipse.edc.connector.controlplane.services.spi.protocol.ProtocolRemoteMessageDispatcher;
import org.eclipse.edc.participantcontext.spi.identity.ParticipantIdentityResolver;
import org.eclipse.edc.policy.model.PolicyType;
import org.eclipse.edc.protocol.spi.ProtocolWebhookResolver;
import org.eclipse.edc.spi.monitor.Monitor;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.statemachine.retry.EntityRetryProcessFactory;



public class ProviderContractProcessor extends AbstractContractProcessor{

    private final ProtocolWebhookResolver protocolWebhookResolver;	
    private final ParticipantIdentityResolver identityResolver;    
    private final ContractNegotiationObservable observable;
    private final Clock clock;       
    
	public ProviderContractProcessor(EntityRetryProcessFactory entityRetryProcessFactory, ProtocolWebhookResolver protocolWebhookResolver, 
			ParticipantIdentityResolver identityResolver, ContractNegotiationObservable observable, 
			ContractNegotiationStore store, ProtocolRemoteMessageDispatcher messageDispatcher, Clock clock, Monitor monitor) {
    	
		super(entityRetryProcessFactory, observable, store, messageDispatcher, monitor);
    	
        this.protocolWebhookResolver = protocolWebhookResolver;
        this.identityResolver = identityResolver;        
        this.observable = observable;     
        this.clock = clock;        
	}

    public CompletableFuture<StatusResult<Void>> processOffering(ContractNegotiation negotiation) {
        var callbackAddress = protocolWebhookResolver.getWebhook(negotiation.getParticipantContextId(), negotiation.getProtocol());
        if (callbackAddress == null) {
            var message = "No callback address found for protocol: %s".formatted(negotiation.getProtocol());
            transitionToTerminated(negotiation, message);
            return CompletableFuture.completedFuture(StatusResult.fatalError(message));
        }

        var messageBuilder = ContractOfferMessage.Builder.newInstance()
                .contractOffer(negotiation.getLastContractOffer())
                .callbackAddress(callbackAddress.url());

        return dispatch(messageBuilder, negotiation, ContractNegotiationAck.class, "[Provider] send offer")
                .onSuccess(this::transitionToOffered)
                .onFailure((n, throwable) -> transitionToOffering(n))
                .onFinalFailure((n, throwable) -> transitionToTerminating(n, format("Failed to send offer to consumer: %s", throwable.getMessage())))
                .execute();
    }	
    
    public CompletableFuture<StatusResult<Void>> processRequested(ContractNegotiation negotiation) {
    	return CompletableFuture.completedFuture(transitionToAgreeing(negotiation));
    }      

    public CompletableFuture<StatusResult<Void>> processAccepted(ContractNegotiation negotiation) {
    	return CompletableFuture.completedFuture(transitionToAgreeing(negotiation));
    } 
    
    public CompletableFuture<StatusResult<Void>> processAgreeing(ContractNegotiation negotiation) {
        var callbackAddress = protocolWebhookResolver.getWebhook(negotiation.getParticipantContextId(), negotiation.getProtocol());
        if (callbackAddress == null) {
            var message = "No callback address found for protocol: %s".formatted(negotiation.getProtocol());
            transitionToTerminated(negotiation, message);
            return CompletableFuture.completedFuture(StatusResult.fatalError(message));
        }

        var agreement = Optional.ofNullable(negotiation.getContractAgreement())
                .orElseGet(() -> {
                    var lastOffer = negotiation.getLastContractOffer();
                    var protocol = negotiation.getProtocol();
                    var providerId = identityResolver.getParticipantId(negotiation.getParticipantContextId(), protocol);

                    var contractPolicy = lastOffer.getPolicy().toBuilder().type(PolicyType.CONTRACT)
                            .assignee(negotiation.getCounterPartyId())
                            .assigner(providerId)
                            .build();

                    return ContractAgreement.Builder.newInstance()
                            .contractSigningDate(clock.instant().getEpochSecond())
                            .providerId(providerId)
                            .consumerId(negotiation.getCounterPartyId())
                            .policy(contractPolicy)
                            .assetId(lastOffer.getAssetId())
                            .participantContextId(negotiation.getParticipantContextId())
                            .build();
                });

        var messageBuilder = ContractAgreementMessage.Builder.newInstance()
                .callbackAddress(callbackAddress.url())
                .contractAgreement(agreement);

        return dispatch(messageBuilder, negotiation, Object.class, "[Provider] send agreement")
                .onSuccess((n, result) -> transitionToAgreed(n, agreement))
                .onFailure((n, throwable) -> transitionToAgreeing(n))
                .onFinalFailure((n, throwable) -> transitionToTerminating(n, format("Failed to send agreement to consumer: %s", throwable.getMessage())))
                .execute();
    } 
    
    public CompletableFuture<StatusResult<Void>> processVerified(ContractNegotiation negotiation) {
    	return CompletableFuture.completedFuture(transitionToFinalizing(negotiation));
    }    
    
    public CompletableFuture<StatusResult<Void>> processFinalizing(ContractNegotiation negotiation) {
        var messageBuilder = ContractNegotiationEventMessage.Builder.newInstance()
                .type(ContractNegotiationEventMessage.Type.FINALIZED)
                .policy(negotiation.getContractAgreement().getPolicy());

        return dispatch(messageBuilder, negotiation, Object.class, "[Provider] send finalization")
                .onSuccess((n, result) -> transitionToFinalized(n))
                .onFailure((n, throwable) -> transitionToFinalizing(n))
                .onFinalFailure((n, throwable) -> transitionToTerminating(n, format("Failed to send finalization to consumer: %s", throwable.getMessage())))
                .execute();
    }    
    
    private StatusResult<Void> transitionToOffering(ContractNegotiation negotiation) {
        negotiation.transitionOffering();
        return update(negotiation);
    }    
    
    private StatusResult<Void> transitionToOffered(ContractNegotiation negotiation, ContractNegotiationAck ack) {
        negotiation.transitionOffered();
        negotiation.setCorrelationId(ack.getConsumerPid());
        return update(negotiation).onSuccess(v -> observable.invokeForEach(l -> l.offered(negotiation)));
    }  

    private StatusResult<Void> transitionToAgreeing(ContractNegotiation negotiation) {
        negotiation.transitionAgreeing();
        return update(negotiation);
    }    
    
    private StatusResult<Void> transitionToAgreed(ContractNegotiation negotiation, ContractAgreement agreement) {
        negotiation.setContractAgreement(agreement);
        negotiation.transitionAgreed();
        return update(negotiation).onSuccess(v -> observable.invokeForEach(l -> l.agreed(negotiation)));
    } 
    
    private StatusResult<Void> transitionToFinalizing(ContractNegotiation negotiation) {
        negotiation.transitionFinalizing();
        return update(negotiation);
    }  
    
    private StatusResult<Void> transitionToFinalized(ContractNegotiation negotiation) {
        negotiation.transitionFinalized();
        return update(negotiation).onSuccess(v -> observable.invokeForEach(l -> l.finalized(negotiation)));
    }    
}
