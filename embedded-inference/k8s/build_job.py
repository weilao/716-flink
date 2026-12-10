"""Compile the application against a packaged embedded job and a Maven repository."""
from pathlib import Path as P
import sys
k=P(__file__).resolve().parent
embedded=k.parent
deploy=embedded.parent
import os,tempfile,subprocess,shutil
m2=P(sys.argv[1]).resolve()
app=embedded/'target/embedded-inference-1.1.0.jar'
target=embedded/'target/k8s';target.mkdir(exist_ok=True)
fusion=deploy/'fa-job/src/main/java/org/example/marine'
es=embedded/'src/main/java/org/example/marine/embedded'
with tempfile.TemporaryDirectory() as temp:
 jars=[app]+list((m2/'org/apache/flink').glob('*/2.3.0/*.jar'))+list((m2/'org/apache/flink').glob('flink-shaded-*/**/*.jar'))+[m2/'com/alibaba/pemja/0.5.7/pemja-0.5.7.jar']
 javac=str(P(os.environ['JAVA_HOME'])/'bin/javac')
 application = [es/name for name in ('EmbeddedJob.java', 'NativeSession.java', 'ReportDatabaseSink.java',
                'QwenOperator.java', 'SingleRequestDecode.java', 'BatchRequestDecode.java', 'IncrementalKvFiles.java',
                'AsyncKvCheckpointFiles.java', 'AsyncKvCheckpointFuture.java', 'AsyncKvCheckpointLease.java',
                'S3ChecksumClient.java', 'KvUploadVerifier.java', 'ChecksumCapability.java')]
 application += [k/'ReviewWorkflow.java', k/'AgentReportOperator.java', k/'FusedReplayJob.java']
 application += [fusion/name for name in ('ModelResponseJson.java','MarineReportPrompts.java','MarineFusionLogic.java','MarineFusionFunction.java')]
 subprocess.run([javac,'-encoding','UTF-8','-classpath',os.pathsep.join(map(str,jars)),'-d',temp,*map(str,application)],check=True)
 out=target/'fused-replay.jar'
 shutil.copy2(app,out)
 subprocess.run(['jar','uf',str(out),'-C',temp,'.'],check=True)
shutil.copy2(m2/'com/alibaba/pemja/0.5.7/pemja-0.5.7.jar',target/'pemja.jar')
print('Built',out,flush=True)
