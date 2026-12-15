package org.youdatax.controlp.transfer.processor;

import static org.eclipse.edc.connector.controlplane.transfer.spi.types.TransferProcess.Type.PROVIDER;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import org.eclipse.edc.connector.controlplane.policy.spi.store.PolicyArchive;
import org.eclipse.edc.connector.controlplane.services.spi.protocol.ProtocolRemoteMessageDispatcher;
import org.eclipse.edc.connector.controlplane.transfer.spi.observe.TransferProcessObservable;
import org.eclipse.edc.connector.controlplane.transfer.spi.observe.TransferProcessStartedData;
import org.eclipse.edc.connector.controlplane.transfer.spi.store.TransferProcessStore;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.DataAddressStore;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.TransferProcess;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.protocol.TransferProcessAck;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.protocol.TransferRemoteMessage;
import org.eclipse.edc.spi.monitor.Monitor;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.spi.result.StoreResult;

public class AbstractTransferProcessor {

    private final TransferProcessObservable observable;	
    private final PolicyArchive policyArchive;        
    private final TransferProcessStore store;
    private final DataAddressStore dataAddressStore;    
    private final ProtocolRemoteMessageDispatcher messageDispatcher;    
    private final Monitor monitor;	

    public AbstractTransferProcessor(TransferProcessObservable observable, PolicyArchive policyArchive,
    		TransferProcessStore store, DataAddressStore dataAddressStore,
    		ProtocolRemoteMessageDispatcher messageDispatcher, Monitor monitor) {
    	
        this.observable = observable;     
        this.policyArchive = policyArchive;        
        this.store = store;   
        this.dataAddressStore = dataAddressStore;     
        this.messageDispatcher = messageDispatcher;       
        this.monitor = monitor;           
    }
 
    protected <T, M extends TransferRemoteMessage, B extends TransferRemoteMessage.Builder<M, B>> CompletableFuture<StatusResult<T>> dispatch(B messageBuilder, TransferProcess process, Class<T> responseType) {

        var contractPolicy = policyArchive.findPolicyForContract(process.getContractId());

        messageBuilder.protocol(process.getProtocol())
                .counterPartyAddress(process.getCounterPartyAddress())
                .processId(Optional.ofNullable(process.getCorrelationId()).orElse(process.getId()))
                .policy(contractPolicy);

        if (process.lastSentProtocolMessage() != null) {
            messageBuilder.id(process.lastSentProtocolMessage());
        }

        if (process.getType() == PROVIDER) {
            messageBuilder.consumerPid(process.getCorrelationId())
                    .providerPid(process.getId())
                    .counterPartyId(contractPolicy.getAssignee());
        } else {
            messageBuilder.consumerPid(process.getId())
                    .providerPid(process.getCorrelationId())
                    .counterPartyId(contractPolicy.getAssigner());
        }

        var message = messageBuilder.build();

        process.lastSentProtocolMessage(message.getId());

        return messageDispatcher.dispatch(process.getParticipantContextId(), responseType, message);
    }

    protected void transitionToInitial(TransferProcess process) {
        process.transitionInitial();
        update(process);
    }

    private void transitionToRequesting(TransferProcess process) {
        process.transitionRequesting();
        update(process);
    }

    private void transitionToRequested(TransferProcess transferProcess, TransferProcessAck ack) {
        transferProcess.transitionRequested();
        transferProcess.setCorrelationId(ack.getProviderPid());
        update(transferProcess);
        observable.invokeForEach(l -> l.requested(transferProcess));
    }

    private void transitionToStarting(TransferProcess transferProcess) {
        transferProcess.transitionStarting();
        update(transferProcess);
    }

    private void transitionToStarted(TransferProcess transferProcess) {
        transferProcess.transitionStarted();
        update(transferProcess);
        var transferStartedData = TransferProcessStartedData.Builder.newInstance()
                .dataAddress(transferProcess.getContentDataAddress())
                .build();
        observable.invokeForEach(l -> l.started(transferProcess, transferStartedData));
    }    
    


    private void transitionToTerminating(TransferProcess process, String message, Throwable... errors) {
        monitor.warning(message, errors);
        process.transitionTerminating(message);
        update(process);
    }    
    
//    private void transitionToTerminated(TransferProcess process, Throwable throwable) {
//        transitionToTerminated(process, throwable.getMessage());
//    }

    protected void transitionToTerminated(TransferProcess process, String message) {
        process.setErrorDetail(message);
        monitor.warning(message);
        transitionToTerminated(process);
    }

    protected void transitionToTerminated(TransferProcess process) {
        process.transitionTerminated();
        update(process).compose(i -> dataAddressStore.remove(process))
                .onSuccess(i -> observable.invokeForEach(l -> l.terminated(process)));
    }   
    
    protected StoreResult<Void> update(TransferProcess entity) {
        return store.save(entity)
                .onSuccess(ignored -> {
                    var error = entity.getErrorDetail() == null ? "" : ". errorDetail: " + entity.getErrorDetail();

                    monitor.debug(() -> "%s %s is now in state %s%s"
                            .formatted(entity.getClass().getSimpleName(),
                                    entity.getId(), entity.stateAsString(), error));
                });
    }    	
}
