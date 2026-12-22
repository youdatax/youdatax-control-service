package org.youdatax.controlp.transfer.processor;

import static org.eclipse.edc.statemachine.retry.processor.Process.futureResult;
import static org.eclipse.edc.statemachine.retry.processor.Process.result;

import java.util.concurrent.CompletableFuture;

import org.eclipse.edc.connector.controlplane.policy.spi.store.PolicyArchive;
import org.eclipse.edc.connector.controlplane.services.spi.protocol.ProtocolRemoteMessageDispatcher;
import org.eclipse.edc.connector.controlplane.transfer.spi.flow.DataFlowController;
import org.eclipse.edc.connector.controlplane.transfer.spi.observe.TransferProcessObservable;
import org.eclipse.edc.connector.controlplane.transfer.spi.store.TransferProcessStore;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.DataAddressStore;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.TransferProcess;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.protocol.TransferProcessAck;
import org.eclipse.edc.connector.controlplane.transfer.spi.types.protocol.TransferRequestMessage;
import org.eclipse.edc.protocol.spi.ProtocolWebhookResolver;
import org.eclipse.edc.spi.monitor.Monitor;
import org.eclipse.edc.spi.response.StatusResult;
import org.eclipse.edc.spi.result.StoreResult;
import org.eclipse.edc.statemachine.retry.EntityRetryProcessFactory;

public class ConsumerTransferProcessor extends AbstractTransferProcessor{
	
    private final PolicyArchive policyArchive;
    private final EntityRetryProcessFactory entityRetryProcessFactory;
    private final DataFlowController dataFlowController;    
    private final TransferProcessObservable observable;        
    private final TransferProcessStore store;    
    private final DataAddressStore dataAddressStore;    
    private final ProtocolWebhookResolver protocolWebhookResolver;    
    private final Monitor monitor;
    
    public ConsumerTransferProcessor(PolicyArchive policyArchive,EntityRetryProcessFactory entityRetryProcessFactory,
    	                            DataFlowController dataFlowController, TransferProcessObservable observable, 
    	                            TransferProcessStore store, DataAddressStore dataAddressStore, 
    	                            ProtocolWebhookResolver protocolWebhookResolver, ProtocolRemoteMessageDispatcher messageDispatcher, Monitor monitor) {
    	
    	super(observable, policyArchive, entityRetryProcessFactory, dataFlowController,store, dataAddressStore, messageDispatcher, monitor);
    	
        this.policyArchive = policyArchive;    	
        this.entityRetryProcessFactory = entityRetryProcessFactory;       
        this.dataFlowController = dataFlowController;    
        this.observable = observable;       
        this.store = store;   
        this.dataAddressStore = dataAddressStore;       
        this.protocolWebhookResolver = protocolWebhookResolver;       
        this.monitor = monitor;        
    }
    
    public CompletableFuture<StatusResult<Void>> processConsumerInitial(TransferProcess process) {
        var contractId = process.getContractId();
        var policy = policyArchive.findPolicyForContract(contractId);

        if (policy == null) {
            var message = "Policy not found for contract: " + contractId;
            transitionToTerminated(process, message);
            return CompletableFuture.completedFuture(StatusResult.fatalError(message));
        }

        return entityRetryProcessFactory.retryProcessor(process)
                .doProcess(result("prepare data flow", (t, ignored) -> dataFlowController.prepare(process, policy)))
                .doProcess(result("store eventual data address", (t, response) -> {
                    if (response.getDataAddress() == null) {
                        return StatusResult.success(response);
                    }
                    process.setDataAddressOwner();
                    return dataAddressStore.store(response.getDataAddress(), process).flatMap(StatusResult::from)
                            .map(it -> response);
                }))
                .onSuccess((t, response) -> {
                    process.setDataPlaneId(response.getDataPlaneId());
                    if (response.isAsync()) {
                        process.transitionPreparationRequested();
                        observable.invokeForEach(l -> l.preparationRequested(process));
                    } else {
                        process.transitionRequesting();
                    }
                    update(process);
                })
                .onFailure((t, throwable) -> transitionToInitial(t))
                .onFinalFailure(this::transitionToTerminated)
                .execute();
    }
    
    public CompletableFuture<StatusResult<Void>> processRequesting(TransferProcess process) {
        var callbackAddress = protocolWebhookResolver.getWebhook(process.getParticipantContextId(), process.getProtocol());

        if (callbackAddress == null) {
            var message = "No callback address found for protocol: " + process.getProtocol();
            transitionToTerminated(process, message);
            return CompletableFuture.completedFuture(StatusResult.fatalError(message));
        }

        var agreementId = policyArchive.getAgreementIdForContract(process.getContractId());

        if (agreementId == null) {
            var message = "No agreement found for contract: " + process.getContractId();
            transitionToTerminated(process, message);
            return CompletableFuture.completedFuture(StatusResult.fatalError(message));
        }

        var dataAddress = dataAddressStore.resolve(process).orElse(f -> null);

        var messageBuilder = TransferRequestMessage.Builder.newInstance()
                .callbackAddress(callbackAddress.url())
                .dataAddress(dataAddress)
                .transferType(process.getTransferType())
                .contractId(agreementId);

        return entityRetryProcessFactory.retryProcessor(process)
                .doProcess(futureResult("Dispatch TransferRequestMessage to " + process.getCounterPartyAddress(),
                        (t, c) -> dispatch(messageBuilder, t, TransferProcessAck.class))
                )
                .onSuccess(this::transitionToRequested)
                .onFailure((t, throwable) -> transitionToRequesting(t))
                .onFinalFailure(this::transitionToTerminated)
                .execute();

    }    

//    private void transitionToInitial(TransferProcess process) {
//        process.transitionInitial();
//        update(process);
//    }
 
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
    
    
    private void transitionToTerminated(TransferProcess process, Throwable throwable) {
        transitionToTerminated(process, throwable.getMessage());
    }

//    private void transitionToTerminated(TransferProcess process, String message) {
//        process.setErrorDetail(message);
//        monitor.warning(message);
//        transitionToTerminated(process);
//    }

//    private void transitionToTerminated(TransferProcess process) {
//        process.transitionTerminated();
//        update(process).compose(i -> dataAddressStore.remove(process))
//                .onSuccess(i -> observable.invokeForEach(l -> l.terminated(process)));
//    }   
    
//    private StoreResult<Void> update(TransferProcess entity) {
//        return store.save(entity)
//                .onSuccess(ignored -> {
//                    var error = entity.getErrorDetail() == null ? "" : ". errorDetail: " + entity.getErrorDetail();
//
//                    monitor.debug(() -> "%s %s is now in state %s%s"
//                            .formatted(entity.getClass().getSimpleName(),
//                                    entity.getId(), entity.stateAsString(), error));
//                });
//    } 
    
    
}
