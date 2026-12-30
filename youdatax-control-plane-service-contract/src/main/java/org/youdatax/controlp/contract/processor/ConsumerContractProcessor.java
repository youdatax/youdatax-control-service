package org.youdatax.controlp.contract.processor;

import static java.lang.String.format;
import static org.eclipse.edc.connector.controlplane.contract.spi.types.agreement.ContractNegotiationEventMessage.Type.ACCEPTED;
import static org.eclipse.edc.statemachine.retry.processor.Process.futureResult;

import java.time.Clock;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import org.eclipse.edc.connector.controlplane.contract.spi.negotiation.observe.ContractNegotiationObservable;
import org.eclipse.edc.connector.controlplane.contract.spi.negotiation.store.ContractNegotiationStore;
import org.eclipse.edc.connector.controlplane.contract.spi.types.agreement.ContractAgreementVerificationMessage;
import org.eclipse.edc.connector.controlplane.contract.spi.types.agreement.ContractNegotiationEventMessage;
import org.eclipse.edc.connector.controlplane.contract.spi.types.negotiation.ContractNegotiation;
import org.eclipse.edc.connector.controlplane.contract.spi.types.negotiation.ContractNegotiationTerminationMessage;
import org.eclipse.edc.connector.controlplane.contract.spi.types.negotiation.ContractRequestMessage;
import org.eclipse.edc.connector.controlplane.contract.spi.types.protocol.ContractNegotiationAck;
import org.eclipse.edc.connector.controlplane.services.spi.protocol.ProtocolRemoteMessageDispatcher;
import org.eclipse.edc.protocol.spi.ProtocolWebhookResolver;
import org.eclipse.edc.spi.monitor.Monitor;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.spi.result.StoreResult;
import org.eclipse.edc.spi.types.domain.message.ProcessRemoteMessage;
import org.eclipse.edc.statemachine.retry.EntityRetryProcessConfiguration;
import org.eclipse.edc.statemachine.retry.EntityRetryProcessFactory;
import org.eclipse.edc.statemachine.retry.processor.RetryProcessor;

public class ConsumerContractProcessor extends AbstractContractProcessor{
//    private final EntityRetryProcessFactory entityRetryProcessFactory;
    private final ProtocolWebhookResolver protocolWebhookResolver;	
    private final ContractNegotiationObservable observable;    
    private final ContractNegotiationStore store;
//    private final Clock clock;   
//    private final ProtocolRemoteMessageDispatcher messageDispatcher;    
//    private final Monitor monitor;
    
    public ConsumerContractProcessor(EntityRetryProcessFactory entityRetryProcessFactory,  
    		ProtocolWebhookResolver protocolWebhookResolver, ContractNegotiationObservable observable, 
    		ContractNegotiationStore store, Clock clock, ProtocolRemoteMessageDispatcher messageDispatcher, Monitor monitor) {
       	//this.entityRetryProcessFactory = new EntityRetryProcessFactory(monitor, clock, entityRetryProcessConfiguration);    
       	
    	super(entityRetryProcessFactory, observable,store, messageDispatcher, monitor);
    	
 	
        this.protocolWebhookResolver = protocolWebhookResolver;
        this.observable = observable;        
    	this.store = store;    
//        this.clock = clock;    
//        this.messageDispatcher = messageDispatcher;       
//        this.monitor = monitor;    	
    }

    public CompletableFuture<StatusResult<Void>> processInitial(ContractNegotiation negotiation) {
        return CompletableFuture.completedFuture(transitionToRequesting(negotiation));
    }
    
    public CompletableFuture<StatusResult<Void>> processRequesting(ContractNegotiation negotiation) {
        var callbackAddress = protocolWebhookResolver.getWebhook(negotiation.getParticipantContextId(), negotiation.getProtocol());
        if (callbackAddress == null) {
            var message = "No callback address found for protocol: %s".formatted(negotiation.getProtocol());
            transitionToTerminated(negotiation, message);
            return CompletableFuture.completedFuture(StatusResult.fatalError(message));
        }

        var type = negotiation.getContractOffers().size() == 1 ? ContractRequestMessage.Type.INITIAL : ContractRequestMessage.Type.COUNTER_OFFER;

        var messageBuilder = ContractRequestMessage.Builder.newInstance()
                .contractOffer(negotiation.getLastContractOffer())
                .callbackAddress(callbackAddress.url())
                .type(type);

        return dispatch(messageBuilder, negotiation, ContractNegotiationAck.class, "[Consumer] send request")
                .onSuccess(this::transitionToRequested)
                .onFailure((n, throwable) -> transitionToRequesting(n))
                .onFinalFailure((n, throwable) -> transitionToTerminated(n, format("Failed to request contract to provider: %s", throwable.getMessage())))
                .execute();
    }    
  
    public CompletableFuture<StatusResult<Void>> processAccepting(ContractNegotiation negotiation) {
        var messageBuilder = ContractNegotiationEventMessage.Builder.newInstance().type(ACCEPTED);
        messageBuilder.policy(negotiation.getLastContractOffer().getPolicy());
        return dispatch(messageBuilder, negotiation, Object.class, "[consumer] send acceptance")
                .onSuccess((n, result) -> transitionToAccepted(n))
                .onFailure((n, throwable) -> transitionToAccepting(n))
                .onFinalFailure((n, throwable) -> transitionToTerminating(n, format("Failed to send acceptance to provider: %s", throwable.getMessage())))
                .execute();
    }   
    
    public CompletableFuture<StatusResult<Void>> processAgreed(ContractNegotiation negotiation) {
        return CompletableFuture.completedFuture(transitionToVerifying(negotiation));
    } 
    
    public CompletableFuture<StatusResult<Void>> processVerifying(ContractNegotiation negotiation) {
        var messageBuilder = ContractAgreementVerificationMessage.Builder.newInstance()
                .policy(negotiation.getContractAgreement().getPolicy());

        return dispatch(messageBuilder, negotiation, Object.class, "[consumer] send verification")
                .onSuccess((n, result) -> transitionToVerified(n))
                .onFailure((n, throwable) -> transitionToVerifying(n))
                .onFinalFailure((n, throwable) -> transitionToTerminating(n, format("Failed to send verification to provider: %s", throwable.getMessage())))
                .execute();
    }   
    
    public CompletableFuture<StatusResult<Void>> processTerminating(ContractNegotiation negotiation) {
        var messageBuilder = ContractNegotiationTerminationMessage.Builder.newInstance()
                .rejectionReason(negotiation.getErrorDetail())
                .policy(negotiation.getLastContractOffer().getPolicy());

        return dispatch(messageBuilder, negotiation, Object.class, "[%s] send termination".formatted(negotiation.getType().name()))
                .onSuccess((n, result) -> transitionToTerminated(n))
                .onFailure((n, throwable) -> transitionToTerminating(n))
                .onFinalFailure((n, throwable) -> transitionToTerminated(n, format("Failed to send termination to counter party: %s", throwable.getMessage())))
                .execute();
    }    
    

    
    private StatusResult<Void> transitionToRequesting(ContractNegotiation negotiation) {
        negotiation.transitionRequesting();
        return update(negotiation);
    }
    
    private StatusResult<Void> transitionToRequested(ContractNegotiation negotiation, ContractNegotiationAck ack) {
        negotiation.transitionRequested();
        negotiation.setCorrelationId(ack.getProviderPid());
        return update(negotiation).onSuccess(v -> observable.invokeForEach(l -> l.requested(negotiation)));
    } 
    
    private StatusResult<Void> transitionToVerifying(ContractNegotiation negotiation) {
        negotiation.transitionVerifying();
        return update(negotiation);
    }  
    
    private StatusResult<Void> transitionToVerified(ContractNegotiation negotiation) {
        negotiation.transitionVerified();
        return update(negotiation).onSuccess(v -> observable.invokeForEach(l -> l.verified(negotiation)));
    }    

    private StatusResult<Void> transitionToAccepting(ContractNegotiation negotiation) {
        negotiation.transitionAccepting();
        return update(negotiation);
    }    
    
    private StatusResult<Void> transitionToAccepted(ContractNegotiation negotiation) {
        negotiation.transitionAccepted();
        return update(negotiation).onSuccess(v -> observable.invokeForEach(l -> l.accepted(negotiation)));
    }   


}
