package org.youdatax.controlp.contract.processor;

import static java.lang.String.format;
import static org.eclipse.edc.statemachine.retry.processor.Process.futureResult;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import org.eclipse.edc.connector.controlplane.contract.spi.negotiation.observe.ContractNegotiationObservable;
import org.eclipse.edc.connector.controlplane.contract.spi.negotiation.store.ContractNegotiationStore;
import org.eclipse.edc.connector.controlplane.contract.spi.types.negotiation.ContractNegotiation;
import org.eclipse.edc.connector.controlplane.contract.spi.types.negotiation.ContractNegotiationTerminationMessage;
import org.eclipse.edc.connector.controlplane.services.spi.protocol.ProtocolRemoteMessageDispatcher;
import org.eclipse.edc.spi.monitor.Monitor;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.spi.result.StoreResult;
import org.eclipse.edc.spi.types.domain.message.ProcessRemoteMessage;
import org.eclipse.edc.statemachine.retry.EntityRetryProcessFactory;
import org.eclipse.edc.statemachine.retry.processor.RetryProcessor;

import io.opentelemetry.instrumentation.annotations.WithSpan;

public class AbstractContractProcessor {
    private final EntityRetryProcessFactory entityRetryProcessFactory;
    private final ContractNegotiationObservable observable;        
    private final ContractNegotiationStore store;
    private final ProtocolRemoteMessageDispatcher messageDispatcher;        
    private final Monitor monitor;
    
    public AbstractContractProcessor(EntityRetryProcessFactory entityRetryProcessFactory, ContractNegotiationObservable observable, ContractNegotiationStore store, ProtocolRemoteMessageDispatcher messageDispatcher, Monitor monitor) {
    	this.entityRetryProcessFactory=entityRetryProcessFactory;
        this.observable = observable;      	
    	this.store = store;    
        this.messageDispatcher = messageDispatcher;         	
        this.monitor = monitor;    	    	
    }
    
    @WithSpan
//    @Override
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
    
    protected <T> RetryProcessor<ContractNegotiation, T> dispatch(ProcessRemoteMessage.Builder<?, ?> messageBuilder,
            ContractNegotiation negotiation, Class<T> responseType, String name) {
		messageBuilder.counterPartyAddress(negotiation.getCounterPartyAddress())
		.counterPartyId(negotiation.getCounterPartyId())
		.protocol(negotiation.getProtocol())
		.processId(Optional.ofNullable(negotiation.getCorrelationId()).orElse(negotiation.getId()));
		
		if (negotiation.getType() == ContractNegotiation.Type.CONSUMER) {
		messageBuilder.consumerPid(negotiation.getId()).providerPid(negotiation.getCorrelationId());
		} else {
		messageBuilder.providerPid(negotiation.getId()).consumerPid(negotiation.getCorrelationId());
		}
		
		if (negotiation.lastSentProtocolMessage() != null) {
		messageBuilder.id(negotiation.lastSentProtocolMessage());
		}
		
		var message = messageBuilder.build();
		
		negotiation.lastSentProtocolMessage(message.getId());
		
		return entityRetryProcessFactory.retryProcessor(negotiation)
		.doProcess(futureResult(name, (n, v) -> messageDispatcher.dispatch(negotiation.getParticipantContextId(), responseType, message)));
	}  
    
    protected StatusResult<Void> transitionToTerminating(ContractNegotiation negotiation, String message) {
	  negotiation.transitionTerminating(message);
	  return update(negotiation);
	}

    protected StatusResult<Void> transitionToTerminating(ContractNegotiation negotiation) {
	  negotiation.transitionTerminating();
	  return update(negotiation);
	} 
    
    protected void transitionToTerminated(ContractNegotiation negotiation, String message) {
	  negotiation.setErrorDetail(message);
	  return transitionToTerminated(negotiation);
	}

    protected StatusResult<Void> transitionToTerminated(ContractNegotiation negotiation) {
	  negotiation.transitionTerminated();
	  return update(negotiation).onSuccess(v -> observable.invokeForEach(l -> l.terminated(negotiation)));
	}        
    
    /**
     * Saves the negotiation. Callers must act on the new state (events, follow-up actions) only if the save succeeded.
     */
    protected StoreResult<Void> update(ContractNegotiation entity) {
        return store.save(entity)
                .onSuccess(ignored -> {
                    var error = entity.getErrorDetail() == null ? "" : ". errorDetail: " + entity.getErrorDetail();

                    monitor.debug(() -> "[%s] %s %s is now in state %s%s"
                            .formatted(this.getClass().getSimpleName(), entity.getClass().getSimpleName(),
                                    entity.getId(), entity.stateAsString(), error));
                })
                .onFailure(f -> monitor.warning("%s %s could not be saved in state %s, the result is dropped: %s"
                        .formatted(entity.getClass().getSimpleName(), entity.getId(), entity.stateAsString(), f.getFailureDetail())));
        }    	
     }
