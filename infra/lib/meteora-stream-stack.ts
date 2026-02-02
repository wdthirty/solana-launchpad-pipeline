import * as cdk from 'aws-cdk-lib';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as kinesis from 'aws-cdk-lib/aws-kinesis';
import * as firehose from 'aws-cdk-lib/aws-kinesisfirehose';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as ssm from 'aws-cdk-lib/aws-ssm';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import { Construct } from 'constructs';

export interface MeteoraStreamStackProps extends cdk.StackProps {
  environment: string;
}

export class MeteoraStreamStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props: MeteoraStreamStackProps) {
    super(scope, id, props);

    const { environment } = props;

    // ===== VPC =====
    const vpc = new ec2.Vpc(this, 'MeteoraVpc', {
      maxAzs: 2,
      natGateways: 1, // Cost optimization - use 1 NAT for dev, 2 for prod
      subnetConfiguration: [
        {
          name: 'Public',
          subnetType: ec2.SubnetType.PUBLIC,
          cidrMask: 24,
        },
        {
          name: 'Private',
          subnetType: ec2.SubnetType.PRIVATE_WITH_EGRESS,
          cidrMask: 24,
        },
      ],
    });

    // ===== Secrets =====
    // These secrets should be created manually or via separate stack
    const secrets = secretsmanager.Secret.fromSecretNameV2(
      this,
      'MeteoraSecrets',
      `meteora-stream/${environment}/secrets`
    );

    // ===== Kinesis Streams =====
    const tokensStream = new kinesis.Stream(this, 'TokensStream', {
      streamName: `meteora-tokens-${environment}`,
      shardCount: 1, // Start small, scale as needed
      retentionPeriod: cdk.Duration.hours(24),
    });

    const swapsStream = new kinesis.Stream(this, 'SwapsStream', {
      streamName: `meteora-swaps-${environment}`,
      shardCount: 2, // Higher throughput for swaps
      retentionPeriod: cdk.Duration.hours(24),
    });

    const migrationsStream = new kinesis.Stream(this, 'MigrationsStream', {
      streamName: `meteora-migrations-${environment}`,
      shardCount: 1, // Low volume
      retentionPeriod: cdk.Duration.hours(24),
    });

    // ===== S3 Bucket for Stream Backup (48-hour retention) =====
    const streamBackupBucket = new s3.Bucket(this, 'StreamBackupBucket', {
      bucketName: `meteora-stream-backup-${environment}-${this.account}`,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      autoDeleteObjects: true,
      lifecycleRules: [
        {
          id: 'DeleteAfter48Hours',
          expiration: cdk.Duration.hours(48),
          enabled: true,
        },
      ],
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      encryption: s3.BucketEncryption.S3_MANAGED,
    });

    // ===== Firehose IAM Role =====
    const firehoseRole = new iam.Role(this, 'FirehoseRole', {
      assumedBy: new iam.ServicePrincipal('firehose.amazonaws.com'),
    });

    // Grant Firehose read access to Kinesis streams
    tokensStream.grantRead(firehoseRole);
    swapsStream.grantRead(firehoseRole);
    migrationsStream.grantRead(firehoseRole);

    // Grant Firehose write access to S3
    streamBackupBucket.grantReadWrite(firehoseRole);

    // ===== Firehose Delivery Streams =====
    // Tokens stream backup
    const tokensFirehose = new firehose.CfnDeliveryStream(this, 'TokensFirehose', {
      deliveryStreamName: `meteora-tokens-backup-${environment}`,
      deliveryStreamType: 'KinesisStreamAsSource',
      kinesisStreamSourceConfiguration: {
        kinesisStreamArn: tokensStream.streamArn,
        roleArn: firehoseRole.roleArn,
      },
      s3DestinationConfiguration: {
        bucketArn: streamBackupBucket.bucketArn,
        prefix: 'tokens/!{timestamp:yyyy}/!{timestamp:MM}/!{timestamp:dd}/!{timestamp:HH}/',
        errorOutputPrefix: 'errors/tokens/!{firehose:error-output-type}/!{timestamp:yyyy}/!{timestamp:MM}/!{timestamp:dd}/',
        roleArn: firehoseRole.roleArn,
        bufferingHints: {
          intervalInSeconds: 60, // Buffer for 1 minute
          sizeInMBs: 1, // Or 1MB, whichever comes first
        },
        compressionFormat: 'GZIP',
      },
    });

    // Swaps stream backup
    const swapsFirehose = new firehose.CfnDeliveryStream(this, 'SwapsFirehose', {
      deliveryStreamName: `meteora-swaps-backup-${environment}`,
      deliveryStreamType: 'KinesisStreamAsSource',
      kinesisStreamSourceConfiguration: {
        kinesisStreamArn: swapsStream.streamArn,
        roleArn: firehoseRole.roleArn,
      },
      s3DestinationConfiguration: {
        bucketArn: streamBackupBucket.bucketArn,
        prefix: 'swaps/!{timestamp:yyyy}/!{timestamp:MM}/!{timestamp:dd}/!{timestamp:HH}/',
        errorOutputPrefix: 'errors/swaps/!{firehose:error-output-type}/!{timestamp:yyyy}/!{timestamp:MM}/!{timestamp:dd}/',
        roleArn: firehoseRole.roleArn,
        bufferingHints: {
          intervalInSeconds: 60,
          sizeInMBs: 5, // Higher for swaps due to volume
        },
        compressionFormat: 'GZIP',
      },
    });

    // Migrations stream backup
    const migrationsFirehose = new firehose.CfnDeliveryStream(this, 'MigrationsFirehose', {
      deliveryStreamName: `meteora-migrations-backup-${environment}`,
      deliveryStreamType: 'KinesisStreamAsSource',
      kinesisStreamSourceConfiguration: {
        kinesisStreamArn: migrationsStream.streamArn,
        roleArn: firehoseRole.roleArn,
      },
      s3DestinationConfiguration: {
        bucketArn: streamBackupBucket.bucketArn,
        prefix: 'migrations/!{timestamp:yyyy}/!{timestamp:MM}/!{timestamp:dd}/!{timestamp:HH}/',
        errorOutputPrefix: 'errors/migrations/!{firehose:error-output-type}/!{timestamp:yyyy}/!{timestamp:MM}/!{timestamp:dd}/',
        roleArn: firehoseRole.roleArn,
        bufferingHints: {
          intervalInSeconds: 60,
          sizeInMBs: 1,
        },
        compressionFormat: 'GZIP',
      },
    });

    // Ensure Firehose is created after the role has permissions
    tokensFirehose.node.addDependency(firehoseRole);
    swapsFirehose.node.addDependency(firehoseRole);
    migrationsFirehose.node.addDependency(firehoseRole);

    // ===== Stream Gateway (EC2 Instance) =====
    // All processors run on this EC2 instance via systemd

    const streamGatewayLogGroup = new logs.LogGroup(this, 'StreamGatewayLogs', {
      logGroupName: `/ec2/stream-gateway-${environment}`,
      retention: logs.RetentionDays.TWO_WEEKS,
      removalPolicy: cdk.RemovalPolicy.DESTROY,
    });

    // Security group for stream gateway
    const streamGatewaySg = new ec2.SecurityGroup(this, 'StreamGatewaySg', {
      vpc,
      description: 'Security group for Stream Gateway EC2',
      allowAllOutbound: true,
    });
    // Allow SSH for debugging (optional - remove in production)
    streamGatewaySg.addIngressRule(ec2.Peer.anyIpv4(), ec2.Port.tcp(22), 'SSH access');

    // IAM role for EC2 instance
    const streamGatewayRole = new iam.Role(this, 'StreamGatewayRole', {
      assumedBy: new iam.ServicePrincipal('ec2.amazonaws.com'),
      managedPolicies: [
        iam.ManagedPolicy.fromAwsManagedPolicyName('AmazonSSMManagedInstanceCore'),
        iam.ManagedPolicy.fromAwsManagedPolicyName('CloudWatchAgentServerPolicy'),
      ],
    });

    // Grant Kinesis write permissions (for stream-gateway producer)
    tokensStream.grantWrite(streamGatewayRole);
    swapsStream.grantWrite(streamGatewayRole);
    migrationsStream.grantWrite(streamGatewayRole);

    // Grant Kinesis read permissions (for all processors running on EC2)
    tokensStream.grantRead(streamGatewayRole);
    swapsStream.grantRead(streamGatewayRole);
    migrationsStream.grantRead(streamGatewayRole);

    // Grant additional Kinesis permissions for consumers
    streamGatewayRole.addToPrincipalPolicy(
      new iam.PolicyStatement({
        actions: [
          'kinesis:DescribeStream',
          'kinesis:DescribeStreamSummary',
          'kinesis:ListShards',
          'kinesis:GetShardIterator',
          'kinesis:GetRecords',
        ],
        resources: [
          tokensStream.streamArn,
          swapsStream.streamArn,
          migrationsStream.streamArn,
        ],
      })
    );

    // Grant secrets read
    secrets.grantRead(streamGatewayRole);

    // Grant CloudWatch Logs write
    streamGatewayLogGroup.grantWrite(streamGatewayRole);

    // Store the stream names in SSM for the EC2 instance to read
    new ssm.StringParameter(this, 'KinesisTokensStreamParam', {
      parameterName: `/meteora/${environment}/kinesis/tokens-stream`,
      stringValue: tokensStream.streamName,
    });
    new ssm.StringParameter(this, 'KinesisSwapsStreamParam', {
      parameterName: `/meteora/${environment}/kinesis/swaps-stream`,
      stringValue: swapsStream.streamName,
    });
    new ssm.StringParameter(this, 'KinesisMigrationsStreamParam', {
      parameterName: `/meteora/${environment}/kinesis/migrations-stream`,
      stringValue: migrationsStream.streamName,
    });

    // User data script to set up the stream gateway
    const userData = ec2.UserData.forLinux();
    userData.addCommands(
      '#!/bin/bash',
      'set -ex',
      '',
      '# Update system',
      'yum update -y',
      '',
      '# Install Node.js 20',
      'curl -fsSL https://rpm.nodesource.com/setup_20.x | bash -',
      'yum install -y nodejs git',
      '',
      '# Install pnpm',
      'npm install -g pnpm',
      '',
      '# Create app directory',
      'mkdir -p /opt/stream-gateway',
      'cd /opt/stream-gateway',
      '',
      '# Create a simple placeholder - actual code will be deployed via SSM or CodeDeploy',
      'echo "Stream Gateway placeholder" > README.md',
      '',
      '# Install CloudWatch agent for logging',
      'yum install -y amazon-cloudwatch-agent',
      '',
      '# Create CloudWatch agent config',
      `cat > /opt/aws/amazon-cloudwatch-agent/etc/amazon-cloudwatch-agent.json << 'EOF'`,
      '{',
      '  "logs": {',
      '    "logs_collected": {',
      '      "files": {',
      '        "collect_list": [',
      '          {',
      `            "file_path": "/opt/stream-gateway/app.log",`,
      `            "log_group_name": "/ec2/stream-gateway-${environment}",`,
      '            "log_stream_name": "{instance_id}",',
      '            "timezone": "UTC"',
      '          }',
      '        ]',
      '      }',
      '    }',
      '  }',
      '}',
      'EOF',
      '',
      '# Start CloudWatch agent',
      '/opt/aws/amazon-cloudwatch-agent/bin/amazon-cloudwatch-agent-ctl -a fetch-config -m ec2 -s -c file:/opt/aws/amazon-cloudwatch-agent/etc/amazon-cloudwatch-agent.json',
      '',
      '# Signal that instance is ready',
      'echo "Stream Gateway EC2 instance ready for deployment"',
    );

    // Create the EC2 instance
    const streamGatewayInstance = new ec2.Instance(this, 'StreamGatewayInstance', {
      vpc,
      instanceType: ec2.InstanceType.of(ec2.InstanceClass.T3, ec2.InstanceSize.SMALL),
      machineImage: ec2.MachineImage.latestAmazonLinux2023({
        cpuType: ec2.AmazonLinuxCpuType.X86_64,
      }),
      securityGroup: streamGatewaySg,
      role: streamGatewayRole,
      vpcSubnets: { subnetType: ec2.SubnetType.PUBLIC }, // Public for easier SSH access during dev
      userData,
      userDataCausesReplacement: false, // Don't recreate instance on user data changes
    });

    // Tag for identification
    cdk.Tags.of(streamGatewayInstance).add('Name', `stream-gateway-${environment}`);
    cdk.Tags.of(streamGatewayInstance).add('Service', 'stream-gateway');
    cdk.Tags.of(streamGatewayInstance).add('Environment', environment);

    // ===== Outputs =====
    new cdk.CfnOutput(this, 'VpcId', {
      value: vpc.vpcId,
      description: 'VPC ID',
    });

    new cdk.CfnOutput(this, 'TokensStreamArn', {
      value: tokensStream.streamArn,
      description: 'Tokens Kinesis Stream ARN',
    });

    new cdk.CfnOutput(this, 'SwapsStreamArn', {
      value: swapsStream.streamArn,
      description: 'Swaps Kinesis Stream ARN',
    });

    new cdk.CfnOutput(this, 'MigrationsStreamArn', {
      value: migrationsStream.streamArn,
      description: 'Migrations Kinesis Stream ARN',
    });

    new cdk.CfnOutput(this, 'StreamGatewayInstanceId', {
      value: streamGatewayInstance.instanceId,
      description: 'Stream Gateway EC2 Instance ID',
    });

    new cdk.CfnOutput(this, 'StreamGatewayPublicIp', {
      value: streamGatewayInstance.instancePublicIp,
      description: 'Stream Gateway EC2 Public IP',
    });

    new cdk.CfnOutput(this, 'StreamBackupBucketName', {
      value: streamBackupBucket.bucketName,
      description: 'S3 bucket for stream backup (48-hour retention)',
    });

    new cdk.CfnOutput(this, 'StreamBackupBucketArn', {
      value: streamBackupBucket.bucketArn,
      description: 'S3 bucket ARN for stream backup',
    });
  }
}
